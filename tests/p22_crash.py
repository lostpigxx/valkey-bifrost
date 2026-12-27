"""Real SIGKILL boundaries and competing maintenance processes."""
from contextlib import ExitStack
from pathlib import Path
import json
import os
import subprocess
import sys
from tempfile import TemporaryDirectory

from gate import crash
from module import valkey
from p22_archive import provision, Relay, publish, OPTIONS, score, connect, plan, apply, expect_layout
from stack import wait
from bifrost_evidence import Evidence
import bifrost_archive


def child(cfg, cold, point, token):
    c = connect(cfg, cold)
    keep = 1 if point.startswith("collect") else None

    def pause():
        cfg.with_suffix(".paused").touch()
        wait(lambda: False, timeout=60)

    if point == "collect-before-link":
        os.link = lambda *a: pause()
    elif point == "collect-published":
        original = bifrost_archive.publish

        def published(*args):
            original(*args)
            pause()
        bifrost_archive.publish = published
    elif point.endswith("staged"):
        move = c.log._move

        def staged(db, *args):
            db.execute("PRAGMA cache_size=-8")
            move(db, *args)
            pause()
        c.log._move = staged
    apply(c, token, keep=keep)
    assert point.endswith("committed")
    pause()


def kill(cfg, cold, point, token):
    paused = cfg.with_suffix(".paused")
    with subprocess.Popen([sys.executable, __file__, cfg, cold, point, token]) as proc:
        try:
            wait(paused.exists, proc)
        finally:
            if proc.poll() is None:
                crash(proc)
    paused.unlink()


def compete(cfg, cold, *args):
    command = [sys.executable, bifrost_archive.__file__, cfg, cold, *args]
    with ExitStack() as stack:
        group = [stack.enter_context(subprocess.Popen(command, stdout=subprocess.PIPE,
                                                      stderr=subprocess.PIPE)) for _ in range(8)]
        outputs = [p.communicate(timeout=60) for p in group]
        assert sorted(p.returncode for p in group) == [0]+[2]*7, outputs
        for out, err in outputs:
            if err:
                assert not out and json.loads(err)["error"] in {"ValueError", "Isolated"}, err


def check(root, port):
    cfg, cold, _, c = provision(root, [port], "crash")
    w = Relay(c)
    a = publish(w.queue)
    assert w.deliver(a, 60000, **OPTIONS)
    c.freeze()
    states = list(c.log.history())
    tip = c.current()
    for point in ["collect-before-link", "collect-published", "collect-staged",
                  "collect-committed", "restore-staged", "restore-committed"]:
        keep = 1 if point.startswith("collect") else None
        proposed = plan(c, keep=keep)
        kill(cfg, cold, point, proposed["approval"])
        c = connect(cfg, cold)
        switched = point.endswith("committed")
        archived = int((keep == 1) == switched)
        expect_layout(c, states, archived, 1 if archived else len(states))
        assert c.current() == tip and score(c) == b"10"
        assert Evidence(c).require_consistent() == {a: "delivered"}
        if not switched:
            assert plan(c, keep=keep) == proposed
        print("P22 killed", point, "passed")
    compete(cfg, cold, "collect", "1", plan(c, keep=1)["approval"])
    expect_layout(c, states, 1, 1)
    compete(cfg, cold, "restore", plan(c)["approval"])
    expect_layout(c, states, 0, len(states))
    assert c.rotate(c.preview()["plan"]) == 2
    assert not Relay(c).deliver(a, 60000, **OPTIONS) and score(c) == b"10"
    print("P22 eight processes per action, one collection and one restoration passed")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:])
    else:
        with TemporaryDirectory(prefix="p22-crash-") as tmp, valkey("backend=memory") as p:
            check(Path(tmp), p)
