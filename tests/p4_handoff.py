"""Serialize a live writer, competing coordinators and an ABA owner change."""
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from gate import blocked, complete, control, crash
from module import Client, valkey
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

X, Y, UNUSED = "{demo}x", "{demo}y", "{demo}z"


def fenced(c, rid):
    for args in (("GET", X), ("RESULT", X, rid), ("GET", UNUSED), ("SET", UNUSED, 9),
                 ("INCRBY", X, 2, "ID", rid), ("MGET", X, Y), ("MSET", X, 7, Y, 8)):
        reply = c("BR." + args[0], *args[1:])
        assert str(reply).startswith("-FENCED"), (args, reply)


def check(pd):
    separated = split(pd)
    rid = token(300000)
    with ExitStack() as stack:
        def connect(owner, epoch):
            port = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=16",
                                              f"owner={owner}", f"epoch={epoch}"))
            return stack.enter_context(Client(port))

        a, b = connect(1, 1), connect(2, 2)
        assert a("BR.MSET", X, 40, Y, 8) == "OK"
        assert a("BR.GET", X) == a("BR.GET", X) == b"40"
        fenced(b, rid)
        # The writer owns the stripe before the coordinator starts its transaction.
        with blocked(pd, "staged", ("BR.INCRBY", X, 2, "ID", rid)) as (writer, _, c):
            with control("locking", pd, 903, 1, 1, 2) as (handoff, proc):
                handoff.resume()
                assert a("BR.GET", X) == b"40"
                writer.resume()
                assert c.read() == 42
                assert complete(proc) == "slot=903 owner=2 epoch=2 revision=3"
        fenced(a, rid)
        fenced(connect(1, 1), rid)
        assert b("BR.RESULT", X, rid) == 42
        assert b("BR.GET", X) == b("BR.GET", X) == b"42"

        # This time the coordinator owns all stripes while an old writer starts.
        with control("staged", pd, 903, 2, 2, 1) as (handoff, proc):
            with blocked(pd, "locking", ("BR.MSET", X, 9, Y, 9),
                         "owner=2", "epoch=2") as (writer, _, c):
                writer.resume()
                assert b("BR.MGET", X, Y) == [b"42", b"8"]
                handoff.resume()
                assert complete(proc) == "slot=903 owner=1 epoch=3 revision=3"
                assert c.read().startswith("-FENCED")
        fenced(a, rid)  # Same owner number, obsolete epoch.
        fenced(b, rid)
        current = connect(1, 3)
        assert current("BR.INCRBY", X, 2, "ID", rid) == 42
        assert current("BR.MGET", X, Y) == [b"42", b"8"]

        # Exactly one coordinator with identical expectations may advance the epoch.
        def compete(new):
            with control("locking", pd, 903, 1, 3, new) as (gate, proc):
                ready.wait()
                gate.resume()
                out, err = proc.communicate(timeout=15)
                return new, proc.returncode, out.strip(), err

        ready = Barrier(2, timeout=8)
        with ThreadPoolExecutor(2) as pool:
            races = list(pool.map(compete, [3, 4]))
        winners = [owner for owner, code, _, _ in races if code == 0]
        assert len(winners) == 1, races
        winner = winners[0]
        assert ctl(pd, 903) == f"slot=903 owner={winner} epoch=4 revision=3"
        for owner, code, _, err in races:
            if code:
                assert "FENCED" in err, races
                fenced(connect(owner, 4), rid)
        fenced(current, rid)

        # Metadata-only transfer is a real 1PC. Kill the CLI after commit,
        # recover its outcome by reading status, never resubmit the transfer.
        with control("one_pc", pd, 903, winner, 4, 5) as (_, proc):
            crash(proc)
        assert ctl(pd, 903) == "slot=903 owner=5 epoch=5 revision=3"
        fenced(connect(winner, 4), rid)
        final = connect(5, 5)
        assert final("BR.MGET", X, Y, UNUSED) == [b"42", b"8", None]
        assert final("BR.RESULT", X, rid) == 42
        assert final("BR.INCR", UNUSED) == 1
        assert final("BR.INCR", X) == 43
        assert ctl(pd, 903) == "slot=903 owner=5 epoch=5 revision=5"
        assert separated()
        print("Writer-first, handoff-first, ABA, competing coordinators and lost 1PC ack passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
