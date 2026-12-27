"""Recover original facts, deny delayed commands, and keep one authoritative ledger."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p18_admin import config, connect as legacy
from p18_control import fixture as both, fails, Isolated
from p18_guard import Relay, publish, score, intercept, OPTIONS, Check, ConditionFailed
from p18_restore import Paused
from bifrost_archive import connect, plan, apply
from bifrost_control import digest, pack
from bifrost_evidence import Evidence


def fixture(check):
    if sys.argv[1:] == ["--memory"]:
        with TemporaryDirectory(prefix="p22-memory-") as tmp, valkey("backend=memory") as p:
            check(Path(tmp), [p])
    else:
        assert not sys.argv[1:]
        both(check)


def provision(root, ports, tag, ext=False):
    folder = root/tag
    folder.mkdir()
    cfg = config(folder, ports, ext)
    cfg_data = json.loads(cfg.read_bytes())
    for side in ("source", "target"):
        cfg_data[side]["name"] += tag.encode().hex()
    cfg.write_text(json.dumps(cfg_data))
    cold = folder/"archive"
    cold.mkdir()
    original = legacy(cfg, create=True)
    original.provision()
    return cfg, cold, original, connect(cfg, cold)


def expect_layout(c, states, segments, kept):
    tip = bytes(32)
    for i, state in enumerate(states):
        tip = digest(i, tip, pack(state))
    log = c.log
    info = log.verify()
    assert info["count"] == len(states) and info["archived"] == len(states)-kept
    assert info["segments"] == segments and info["retained"] == kept
    assert info["tip"] == tip.hex() == c.current()[1]
    assert list(log.history()) == states
    for n in {0, len(states)-1, len(states)-kept}:
        assert log.record(n) == states[n]
    for n in (len(states), -1, False):
        fails(ValueError, lambda: log.record(n))
    with closing(sqlite3.connect(log.path)) as db:
        table = "online22" if segments else "history"
        assert db.execute("SELECT count(*) FROM "+table).fetchone() == (kept,)
        assert db.execute("SELECT * FROM tip").fetchone() == (1, len(states)-1, tip)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def check(root, ports):
    for ext in (False, True):
        cfg, cold, original, c = provision(root, ports, str(ext), ext)
        w = Relay(original)
        a = publish(w.queue, b"paid\x00\xff")
        assert w.deliver(a, 60000, **OPTIONS)
        b = publish(w.queue, b"retired")
        d = w.box.claim(b, 60000)
        fails(ConditionFailed, lambda: w.process(d, changes=[Check(b"allow", b"ok")]))
        assert w.retire(d, w.attempt(b).nonce) is None
        z = publish(w.queue, b"accepted")
        fails(InterruptedError, lambda: Paused(original).deliver(z, 60000, **OPTIONS))
        e = publish(w.queue, b"new")
        f = publish(w.queue, b"pending")
        fails(ConditionFailed, lambda: w.deliver(f, 60000, changes=[Check(b"allow", b"ok")]))
        expected = {a: "delivered", b: "retired", z: "confirmable", e: "new", f: "pending"}
        assert Evidence(c).require_consistent() == expected and score(c) == b"20"
        fails(Isolated, lambda: plan(c, keep=1))
        # A recorded but unsent business frame cannot be classified by compaction.
        cmd = intercept(original.sites[0], lambda: w.queue.enqueue(b"late", b"never"))
        c.freeze()
        fails(Isolated, lambda: plan(c, keep=1))
        assert not list(cold.iterdir())
        assert c.rotate(c.preview()["plan"]) == 2
        c.freeze()
        states = list(original.log.history())
        evidence = Evidence(c)
        manifest = cold.parent/"facts"
        evidence.export(manifest)
        for keep in (True, 0, -1, len(states), len(states)+1):
            fails(ValueError, lambda: plan(c, keep=keep))
        p = plan(c, keep=1)
        assert p == plan(c, keep=1) and p["stop"] == len(states)-1
        fails(Isolated, lambda: apply(c, p["approval"], keep=2))
        fails(Isolated, lambda: apply(c, "other", keep=1))
        assert not list(cold.iterdir())
        expect_layout(c, states, 0, len(states))
        reply = apply(c, p["approval"], keep=1)
        assert reply == c.log.verify()
        expect_layout(c, states, 1, 1)
        # Old SQLite clients fail even if they held a handle before collection.
        fails(Isolated, lambda: legacy(cfg))
        fails(sqlite3.OperationalError, original.current)
        fails(sqlite3.OperationalError, original.freeze)
        fails(ValueError, lambda: plan(c, keep=1))
        evidence.verify(manifest)
        assert Evidence(c).require_consistent() == expected
        head = c.current()
        with Raw(ports[0]) as client:
            assert client(*cmd) == [0, []]
        assert c.current() == head
        c = connect(cfg, cold)
        old_restore = plan(c)
        assert c.rotate(c.preview()["plan"]) == 3
        active = Relay(c)
        assert not active.deliver(a, 60000, **OPTIONS)
        assert active.queue.state(b"late").payload is None
        assert active.deliver(e, 60000, **OPTIONS) and score(c) == b"30"
        expected[e] = "delivered"
        c.freeze()
        fails(Isolated, lambda: apply(c, old_restore["approval"]))
        states = list(c.log.history())
        apply(c, plan(c, keep=3)["approval"], keep=3)
        expect_layout(c, states, 2, 3)
        assert Evidence(c).require_consistent() == expected
        stale = plan(c)
        mirror = cfg.parent/"mirror"
        mirror.mkdir()
        assert c.log.mirror(mirror) == c.log.verify()
        for segment in cold.glob("*.bf22"):
            segment.unlink()
        fails(Isolated, c.current)
        c = connect(cfg, mirror)
        expect_layout(c, states, 2, 3)
        fails(Isolated, lambda: apply(c, stale["approval"]))
        before = plan(c)
        assert before["action"] == "restore" and before["stop"] == len(states)-3
        apply(c, before["approval"])
        expect_layout(c, states, 0, len(states))
        # A full restore keeps archived copies, while stale approvals cannot
        # reapply a collect/restore cycle with the very same control tip.
        approval = plan(c, keep=3)["approval"]
        apply(c, approval, keep=3)
        fails(Isolated, lambda: apply(c, before["approval"]))
        apply(c, plan(c)["approval"])
        fails(Isolated, lambda: apply(c, approval, keep=3))
        original = legacy(cfg)
        assert list(original.log.history()) == states
        assert original.rotate(original.preview()["plan"]) == 4
        assert Evidence(original).require_consistent() == expected
        assert not Relay(original).deliver(a, 60000, **OPTIONS)
        assert score(original) == b"30"
        print("P22 two segments, legacy exclusion, exact restore and five event states passed", ext)


if __name__ == "__main__":
    fixture(check)
