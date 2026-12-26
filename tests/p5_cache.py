"""Stale fills, negative entries and handoff fencing across active processes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier

from gate import blocked
from module import Client, valkey
from p5_hash import K, F
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd):
    separated = split(pd)
    with ExitStack() as stack:
        def instance(owner=1, epoch=1):
            port = stack.enter_context(valkey(f"pd_endpoints={pd}", f"owner={owner}",
                                              f"epoch={epoch}", "cache_entries=32"))
            return port, stack.enter_context(Client(port))

        p, a = instance()
        q, b = instance()
        expiring = b"{demo}expires-during-lock"
        assert a("BR.HSET", expiring, "old", 10, "n", 9) == 2
        assert a("BR.PEXPIRE", expiring, 3000) == 1
        with blocked(pd, "locked", ("BR.HINCRBY", expiring, "n", 1)) as (gate, _, writer):
            assert b("BR.PTTL", expiring) > 0
            wait(lambda: b("BR.TYPE", expiring) == "none")
            gate.resume()
            assert writer.read() == 1
        assert b("BR.HGETALL", expiring) == [b"n", b"1"]
        assert b("BR.PTTL", expiring) == -1
        assert a("BR.HSET", K, F, 1) == 1
        for field, expected in [(F, b"1"), (b"", None)]:
            assert b("BR.HGET", K, field) == b("BR.HGET", K, field) == expected
        assert b.stats()["bifrost_cache_hits"] >= 2
        with blocked(pd, "hash_fill", ("BR.HGET", K, F), "cache_entries=8") as (gate, _, slow):
            with Client(slow.conn.getpeername()[1]) as new:
                assert a("BR.HSET", K, F, 2, "", 9) == 1
                assert new("BR.HGET", K, F) == b"2"
                gate.resume()
                assert slow.read() == b"1"
                assert new("BR.HGET", K, F) == b"2"
                assert new.stats()["bifrost_cache_hits"] > 0
        assert b("BR.HGET", K, "") == b"9"
        assert a("BR.HDEL", K, "") == 1
        assert b("BR.HGET", K, "") is None
        assert a("BR.PEXPIRE", K, 500) == 1
        assert b("BR.HGET", K, F) == b"2"
        wait(lambda: b("BR.HGET", K, F) is None)
        assert a("BR.HSET", K, F, 40) == 1
        rid = token(300000)
        start = Barrier(12, timeout=15)

        def worker(i):
            with Client((p, q)[i % 2]) as c:
                start.wait()
                assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 42
                assert c("BR.HSET", K, str(i), i) == 1
                return c("BR.HSETNX", K, "winner", i)

        with ThreadPoolExecutor(12) as pool:
            assert sum(pool.map(worker, range(12))) == 1
        assert a("BR.HLEN", K) == b("BR.HLEN", K) == 14
        assert a("BR.HGET", K, F) == b("BR.HGET", K, F) == b"42"
        with blocked(pd, "locking", ("BR.HSET", K, F, 99)) as (gate, _, writer):
            assert "owner=2 epoch=2" in ctl(pd, 903, 1, 1, 2)
            gate.resume()
            assert writer.read().startswith("-FENCED")
        _, current = instance(2, 2)
        assert current("BR.HINCRBY", K, F, 2, "ID", rid) == 42
        assert current("BR.HINCRBY", K, F, 1) == 43
        _, restarted = instance()
        for old in (a, b, restarted):
            for args in [("BR.HGET", K, F), ("BR.HGETALL", K), ("BR.HSCAN", K, 0),
                         ("BR.HSET", K, F, 0), ("BR.HINCRBY", K, F, 2, "ID", rid),
                         ("BR.RESULT", K, rid)]:
                assert old(*args).startswith("-FENCED")
        assert current("BR.HGET", K, F) == b"43"
        assert separated()
        print("Hash cache fills, 12 concurrent writers, expiry, handoff and restart passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
