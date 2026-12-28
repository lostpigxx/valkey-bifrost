"""Register, lose the registry acknowledgement, race real plans and hand off partial recovery."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Lock
from unittest.mock import patch
import time

from p41_forks import candidates, snapshot, Witness, key, backup_sqlite
from p35_rollback import Dynamic, fails, Isolated
from p33_partition import cut, Link
from p25_cli import cli
from p21_migration import copy
from bifrost_checkpoint import dr
from bifrost_registry import Registered, initialize_registry


def exercise(root):
    with candidates(root) as (old, options, image):
        group = old+sum(options, [])
        before = snapshot(group)
        p = key(old[0])
        db, registry = root/"w", root/"registry"
        legacy = Witness(db)
        initial = legacy.initialize(p)["latest"]
        anchor = initialize_registry(registry)
        def operator(name="Alice", path=db, source=registry):
            return Registered(path, source, anchor, p, operator=name, expires=int(time.time())+3600)
        w = operator()
        opened = w.enroll(initial)["latest"]
        assert w.receipt(initial)["latest"] == opened
        fails(Isolated, lambda: w.receipt(None))
        fails(Isolated, legacy.inspect)
        duplicate = root/"duplicate"
        start = Witness(duplicate).initialize(p)
        fails(Isolated, lambda: operator(path=duplicate).enroll(start["latest"]))
        backup_sqlite(db, root/"open")
        backup_sqlite(registry, root/"second")
        fails(Isolated, lambda: operator(source=root/"second").inspect(opened))
        with patch.object(w, "_ack", side_effect=OSError("external receipt unavailable")):
            fails(OSError, lambda: w.publish(opened, old, *image))
        pending = operator("Bob").pending(opened)
        ready = pending["latest"]
        assert pending["state"]["phase"] == "ready"
        for value in [None, opened, ready]:
            fails(Isolated, lambda: w.inspect(value))
        fails(Isolated, lambda: w.resume(opened, "00"*32))
        args = [registry, db, "resume", "--producer", p, "--anchor", anchor,
                "--operator", "Bob", "--latest", opened, "--successor", ready]
        assert cli("bifrost_registry.py", *args) == pending
        assert cli("bifrost_registry.py", *args, ok=False)["isolated"]
        assert w.inspect(ready) == pending
        backup_sqlite(db, root/"saved")
        fails(Isolated, lambda: operator(path=root/"saved").inspect(ready))
        copy(root/"open", db)
        for value in (opened, ready):
            fails(Isolated, lambda: w.inspect(value))
        copy(root/"saved", db)
        assert w.inspect(ready) == pending
        assert snapshot(group) == before
        print("P41 registered", p, initial, opened, ready, "pending recovered")
        path, _, files = image
        plans = [w.plan(ready, old, cs, path, files, rebind=True) for cs in options]
        def inputs(i):
            return old, options[i], path, files, plans[i]["plan"], plans[i]["approval"]
        fails(Isolated, lambda: w.execute("claim", ready, *inputs(0)[:-1], plans[1]["approval"]))
        fails(Isolated, lambda: w.execute("claim", ready, old, options[1], *inputs(0)[2:]))
        with patch("bifrost_registry.time.time_ns", return_value=w.expires*10**9):
            fails(Isolated, lambda: w.execute("claim", ready, *inputs(0)))
        assert snapshot(group) == before
        sync, lock, status = Barrier(2), Lock(), dr.status
        def validate(*args, **kwargs):
            with lock:
                result = status(*args, **kwargs)
            sync.wait(timeout=120)
            return result
        def approve(i):
            try:
                return operator(["Alice", "Bob"][i]).execute("claim", ready, *inputs(i))
            except Isolated:
                return None
        with patch.object(dr, "status", validate), ThreadPoolExecutor(2) as pool:
            decisions = list(pool.map(approve, [0, 1]))
        assert decisions.count(None) == 1
        winner = 1-decisions.index(None)
        claim = decisions[winner]["latest"]
        actual = inputs(winner)
        assert w.inspect(claim)["state"]["decision"]["plan"] == actual[-2]
        fails(Isolated, lambda: w.execute("claim", ready, *actual))
        fails(Isolated, lambda: w.execute("fence", claim, *inputs(1-winner)))
        assert snapshot(group) == before
        print("P41 winner", winner, actual[-1], claim)
        def lose(c, op, *extra):
            client = c.log.client
            t = cut(client, Link(client.peer),
                    lambda: operator("Bob").execute(op, claim, *actual, *extra), sent=True)
            assert c.log.result(t) == "committed" and client.resolve(t.id, refresh=True).applied
            print("P41 cut", op, t.id.hex(), "COMMITTED")
            return operator("Carol").execute("status", claim, *actual)
        partial = lose(old[0], "fence")
        assert list(partial["original"].values()).count("retired28") == 1
        left = snapshot(group)
        with patch.object(old[0].log.client, "_request", side_effect=ConnectionError("unreachable")):
            for op in ("status", "fence", "activate"):
                fails(ConnectionError, lambda: w.execute(op, claim, *actual))
        assert snapshot(group) == left
        handoff = operator("Carol")
        proof = handoff.execute("fence", claim, *actual)
        assert proof == handoff.execute("fence", claim, *actual)
        sealed = snapshot(group)
        with patch.object(old[-1].log.client, "_request", side_effect=ConnectionError("lost")):
            fails(ConnectionError, lambda: handoff.execute("activate", claim, *actual, proof))
        fails(Isolated, lambda: handoff.execute("activate", claim, *actual, dict(proof, retired={})))
        assert snapshot(group) == sealed
        first = min(options[winner][1:], key=key)
        state = lose(first, "activate", proof)
        assert state["destination"][key(first)] == "changing"
        assert list(state["destination"].values()).count("frozen") == 3
        final = operator("Dave").execute("activate", claim, *actual, proof)
        assert final["state"]["phase"] == "open" and final["state"]["seq"] == 4
        assert w.receipt(claim)["latest"] == final["latest"]
        fails(Isolated, lambda: Dynamic(old[0]))
        fails(Isolated, lambda: w.execute("activate", claim, *actual, proof))
        assert all(c.current()[0]["generation"] == 3 for c in options[winner])
        print("P41 open", final["latest"], "4 sealed 4 active generation 3")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
