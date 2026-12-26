"""Cross the expiry boundary with held locks, old snapshots and crashed cleanup."""
from contextlib import ExitStack

from gate import blocked, complete, control, crash
from module import Client, valkey
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd):
    separated = split(pd)
    args = (pd, 903, "sweep", 1, 1)
    x, y = "{demo}ttl", "{demo}receipt"
    with ExitStack() as stack:
        a, b = [stack.enter_context(Client(stack.enter_context(
            valkey(f"pd_endpoints={pd}", "cache_entries=32")))) for _ in range(2)]

        def cached(expected):
            for c in (a, b):
                assert c("BR.GET", x) == c("BR.GET", x) == expected
                assert c("BR.MGET", x, x) == [expected, expected]

        def expired():
            wait(lambda: a("BR.PTTL", x) == -2)
            cached(None)

        assert a("BR.SET", x, 1, "PX", 3000) == "OK"
        cached(b"1")
        # Hold the current values before reading the decision timestamp.
        with blocked(pd, "locked", ("BR.PEXPIRE", x, 60000)) as (gate, _, writer):
            assert b("BR.PTTL", x) > 0
            expired()
            gate.resume()
            assert writer.read() == 0
        expired()
        # The scanner sees an expired record. Replace, then extend its TTL
        # before the cleaner acquires a pessimistic lock on that record.
        with control("candidate", *args) as (gate, proc):
            assert b("BR.SET", x, 2, "NX", "PX", 2000) == "OK"
            assert a("BR.GETEX", x, "PX", 300000) == b"2"
            cached(b"2")
            state = ctl(pd, 903)
            gate.resume()
            assert complete(proc) == "slot=903 data_deleted=0 receipts_deleted=0"
            assert ctl(pd, 903) == state
        assert b("BR.PTTL", x) > 2000
        assert b("BR.PERSIST", x) == 1
        cached(b"2")
        assert a("BR.PTTL", x) == -1

        short, long = token(1500), token(300000)
        assert a("BR.INCRBY", y, 4, "ID", short) == 4
        assert b("BR.INCRBY", y, 3, "ID", long) == 7
        assert b("BR.PEXPIRE", x, 1600) == 1
        cached(b"2")
        expired()
        wait(lambda: str(b("BR.RESULT", y, short)).startswith("-IDEXPIRED"))
        assert ctl(pd, 903).endswith(" revision=7")
        # Data deletion commits first. Kill before its secondaries and before
        # the receipt scan. A new cleanup must only remove the expired receipt.
        with control("primary", *args) as (_, proc):
            crash(proc)
        expired()
        assert ctl(pd, 903).endswith(" revision=8")
        assert a("BR.SET", x, b"\0new", "NX") == "OK"
        cached(b"\0new")
        assert ctl(*args) == "slot=903 data_deleted=0 receipts_deleted=1"
        assert ctl(*args) == "slot=903 data_deleted=0 receipts_deleted=0"
        assert ctl(pd, 903).endswith(" revision=9")
        for c in (a, b):
            assert c("BR.INCRBY", y, 4, "ID", short).startswith("-IDEXPIRED")
            assert c("BR.RESULT", y, long) == 7
            assert c("BR.GET", y) == b"7"
            assert c.stats()["bifrost_cache_hits"] > 0
        cached(b"\0new")
        assert separated()
        print("Expiry under lock, stale sweep, renewal, cleanup crash and receipts passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
