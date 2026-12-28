"""Independent high-water mark, frozen backups and competing control replacements."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Lock
from unittest.mock import patch
import json
import os
import subprocess
import sys

from p35_rollback import (generations, key, markers, verify, cluster, attach, install, score,
                          Isolated, Dynamic, publish, MAIL, fails)
from p21_migration import copy
from p25_cli import cli
from bifrost_checkpoint import Witness, dr
from bifrost_control import Ledger, pack
from bifrost_failover import fence
import bifrost_durable as durable
from bifrost_bundle import seal
from bifrost_transfer import checkpoint


def fault(path, mode):
    row = json.loads(path.with_suffix(".input").read_bytes())
    w = Witness(path)
    before = w.inspect(row["latest"])
    edit = Ledger.edit

    @contextmanager
    def cut(log):
        with edit(log) as state:
            yield state
            if mode == "before":
                os._exit(71)
        os._exit(72)

    with patch.object(Ledger, "edit", cut):
        w._advance(before["state"], before["latest"], **row["changes"])


def cuts(w, before, after):
    # Execute the exact CAS in disposable copies with death inside / after COMMIT.
    path = w.log.path.with_suffix(".copy")
    changes = {k: v for k, v in after["state"].items() if k not in ("seq", "parent")}
    path.with_suffix(".input").write_bytes(pack(dict(latest=before["latest"], changes=changes)))
    for mode, code, observed in (("before", 71, before), ("after", 72, after)):
        copy(w.log.path.with_suffix(".saved"), path)
        assert subprocess.run([sys.executable, __file__, path, mode]).returncode == code
        assert Witness(path).inspect() == observed
        if mode == "after":
            fails(Isolated, lambda: Witness(path).inspect(before["latest"]))
    print("P35 CAS", after["state"]["seq"], after["state"]["phase"], "rollback and lost reply")


def publication(root, c, image):
    path, pin, files = image
    def interrupted(original, *args):
        original(*args)
        raise OSError("lost completion")
    for name, expected, action in (
        ("C19", files["controls"][key(c)], lambda dst: checkpoint(c, dst)),
        ("B25", path, lambda dst: seal(dst, **files)),
    ):
        for i, (module, method) in enumerate(((durable, "write_full"), (os, "fsync"),
                                              (os, "link"), (durable, "sync_directory"))):
            dst = root/f"{name}-{i}"
            call = getattr(module, method)
            with patch.object(module, method, lambda *args: interrupted(call, *args)):
                fails(OSError, lambda: action(dst))
            assert dst.exists() == (i >= 2)
            if dst.exists():
                assert dst.read_bytes() == expected.read_bytes()
                fails(FileExistsError, lambda: action(dst))
        print("P35 publication", name, "four cuts passed")


def exercise(root):
    w = Witness(root/"independent"/"ledger.db")
    w.log.path.parent.mkdir()
    saved = w.log.path.with_suffix(".saved")

    def first(group, image):
        genesis = w.initialize(key(group[0]))
        copy(w.log.path, saved)
        prior = w.publish(genesis["latest"], group, *image)
        cuts(w, genesis, prior)
        copy(w.log.path, root/"obsolete.db")
        assert w.verify(prior["latest"], image[0], image[2])
        copy(w.log.path, saved)
        opened = w.withdraw(prior["latest"])
        cuts(w, prior, opened)
        fails(Isolated, lambda: w.verify(opened["latest"], image[0], image[2]))
        fails(Isolated, lambda: w.publish(opened["latest"], group, *image))

    with generations(root, first) as (old, early, latest), cluster() as (_, a), cluster() as (_, b):
        path, pin, files = latest
        publication(root, old[0], latest)
        before = w.inspect()
        copy(w.log.path, saved)
        ready = w.publish(before["latest"], old, *latest)
        cuts(w, before, ready)
        mark = ready["latest"]
        assert w.verify(mark, path, files) == verify(path, pin, **files)
        start = markers(old), [c.current() for c in old]
        for bad in (None, before["latest"], "00"*32):
            fails(Isolated, lambda: w.verify(bad, path, files))
        for missing in ("absent", "obsolete.db"):
            error = cli("bifrost_checkpoint.py", root/missing, "inspect", "--latest", mark, ok=False)
            assert error["isolated"] and "checkpoint" in error["reason"]
        assert not (root/"absent").exists()
        assert cli("bifrost_checkpoint.py", w.log.path, "inspect", "--latest", mark) == ready
        fails(Isolated, lambda: w.verify(mark, early[0], early[2]))
        for part in files:
            fails(Isolated, lambda: w.verify(mark, path, dict(files, **{part: early[2][part]})))
        assert (markers(old), [c.current() for c in old]) == start
        print("P35 blocked missing, expired, complete rollback and four mixtures", pin, mark)

        def replacement(folder, authority):
            folder.mkdir()
            group = [attach(folder, authority, c) for c in old]
            for k, c in zip(files["controls"], group, strict=True):
                install(c, files["controls"][k], ready_manifest["controls"][k]["digest"])
            return group

        ready_manifest = w.verify(mark, path, files)
        contenders = [replacement(root/f"new{i}", peer) for i, peer in enumerate((a, b))]
        plans = [w.plan(mark, old, cs, path, files, rebind=True) for cs in contenders]
        assert plans[0]["approval"] != plans[1]["approval"]
        def args(i):
            return old, contenders[i], path, files, plans[i]["plan"], plans[i]["approval"]
        frozen = [c.current() for cs in contenders for c in cs]
        fails(Isolated, lambda: w.plan(mark, old, contenders[0], path, files))
        fails(Isolated, lambda: w.execute("claim", mark, *args(0)[:-1], plans[1]["approval"]))
        fails(Isolated, lambda: fence(*args(0)))
        # Hold both operators immediately after read-only validation. The SDK
        # sessions share sockets, so race only their independent SQLite writers.
        assert w.execute("status", mark, *args(0))["phase"] == "ready"
        assert [c.current() for cs in contenders for c in cs] == frozen
        assert (markers(old), [c.current() for c in old]) == start
        copy(w.log.path, saved)
        barrier, socket_lock, read = Barrier(2), Lock(), dr.status
        def synchronized(*args, **kwargs):
            with socket_lock:
                result = read(*args, **kwargs)
            barrier.wait(timeout=90)
            return result
        def compete(i):
            try:
                return Witness(w.log.path).execute("claim", mark, *args(i))
            except Isolated:
                return None
        with patch.object(dr, "status", synchronized), ThreadPoolExecutor(2) as pool:
            results = list(pool.map(compete, [0, 1]))
        assert results.count(None) == 1
        loser = results.index(None)
        winner = 1-loser
        chosen = results[winner]
        cuts(w, ready, chosen)
        receipt = chosen["latest"]
        fails(Isolated, lambda: w.execute("fence", receipt, *args(loser)))
        fails(Isolated, lambda: w.execute("activate", receipt, *args(winner), {}))
        assert (markers(old), [c.current() for c in old]) == start
        proof = w.execute("fence", receipt, *args(winner))
        assert proof == w.execute("fence", receipt, *args(winner))
        fails(Isolated, lambda: w.execute("activate", receipt, *args(winner), dict(proof, retired={})))
        assert markers(old) == start[0]
        copy(w.log.path, saved)
        result = w.execute("activate", receipt, *args(winner), proof)
        assert result.pop("report")["history"][-1]["status"] == "new"
        cuts(w, chosen, result)
        fails(Isolated, lambda: w.execute("fence", receipt, *args(loser)))
        current = contenders[winner]
        for group in (old, contenders[loser]):
            fails(Isolated, lambda: Dynamic(group[0]))
            fails(Isolated, group[0].preview)
        assert all(c.current()[0]["generation"] == 3 for c in current)
        stream = Dynamic(current[0])
        eid = publish(stream, b"third")
        assert stream.subscribe(current[2]).deliver(eid, 60000, **MAIL)
        assert score(current[2]) == b"75"
        print("P35 sole winner", plans[winner]["approval"], "four sealed, generation 3, SQLite 75")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        fault(Path(sys.argv[1]), sys.argv[2])
    else:
        with TemporaryDirectory() as tmp:
            exercise(Path(tmp))
