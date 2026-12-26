"""String contracts on real RESP2/3 connections and conditional races."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
import time

from module import Client, valkey
from regions import split
from stack import tikv, wait


def race(ports, *args):
    barrier = Barrier(12, timeout=10)

    def worker(i):
        with Client(ports[i % len(ports)]) as c:
            barrier.wait()
            return c(*args)

    with ThreadPoolExecutor(12) as pool:
        return list(pool.map(worker, range(12)))


def check(pd=None):
    with ExitStack() as stack:
        opts = [f"pd_endpoints={pd}"] if pd else ["backend=memory"]
        ports = [stack.enter_context(valkey(*opts, "cache_entries=16"))
                 for _ in range(2 if pd else 1)]
        a, b = [stack.enter_context(Client(p)) for p in (ports[0], ports[-1])]
        assert b("HELLO", 3)[b"proto"] == 3
        k, value = b"{demo}\0\xff", b"a\x00\xff"
        assert a("BR.EXISTS", k) == 0
        assert b("BR.TTL", k) == a("BR.PTTL", k) == -2
        assert a("BR.PERSIST", k) == a("BR.EXPIRE", k, 2) == 0
        assert b("BR.SET", k, "x", "XX") is None
        assert a("BR.GETEX", k, "PX", 999) is None
        assert a("BR.SET", k, value, "NX", "PX", 60000) == "OK"
        assert b("BR.GET", k) == b("BR.GET", k) == value
        assert a("BR.EXISTS", k) == 1
        assert b("BR.SET", k, 2, "NX") is None
        assert a("BR.GETEX", k) == value
        for args in [("NX", "XX"), ("xx", "xx"), ("PX", 0), ("EX", 5, "KEEPTTL"),
                     ("PX", 2**63-1), ("EX", 2**63-1), ("KEEPTTL", "keepttl")]:
            assert a("BR.SET", k, 0, *args).startswith("-ERR"), args
        assert a("BR.GETEX", k, "PX", 0).startswith("-ERR")
        assert a("BR.GETEX", k, "KEEPTTL").startswith("-ERR")
        assert b("BR.GET", k) == value
        before = a("BR.PTTL", k)
        assert 0 < before <= 60000
        assert a("BR.SET", k, "1", "keepttl", "xx") == "OK"
        assert b("BR.INCR", k) == 2 and a("BR.DECR", k) == 1
        assert 0 < b("BR.PTTL", k) <= before
        assert b("BR.PERSIST", k) == 1 and a("BR.PERSIST", k) == 0
        assert a("BR.TTL", k) == -1
        assert a("BR.EXPIRE", k, 60) == 1
        assert 0 < b("BR.TTL", k) <= 60
        assert b("BR.GETEX", k, "PERSIST") == b"1" and a("BR.PTTL", k) == -1
        for unit, n in [("EX", 60), ("PX", 60000), ("EXAT", int(time.time())+60),
                        ("PXAT", time.time_ns()//1000000+60000)]:
            assert a("BR.GETEX", k, unit, n) == b"1"
            assert 0 < b("BR.PTTL", k) <= 61000
        assert a("BR.GETEX", k, "PXAT", 1) == b"1"
        assert b("BR.GET", k) is None
        assert b("BR.DECR", k) == -1
        assert a("BR.PEXPIRE", k, 100) == 1
        wait(lambda: b("BR.PTTL", k) == -2)
        assert a("BR.SET", k, 3, "XX") is None
        assert a("BR.SET", k, 3, "NX", "KEEPTTL") == "OK"
        assert b("BR.PTTL", k) == -1
        assert b("BR.EXPIRE", k, 0) == 1 and a("BR.GETDEL", k) is None
        assert b("BR.SET", k, -(2**63)) == "OK"
        assert a("BR.DECR", k).startswith("-ERR")
        assert a("BR.GET", k) == b"-9223372036854775808"
        assert a("BR.PEXPIRE", k, -1) == 1
        for command, expected in [(("BR.SET", k, value, "NX"), "OK"), (("BR.GETDEL", k), value)]:
            results = race(ports, *command)
            assert results.count(expected) == 1 and results.count(None) == 11, results
        assert a("BR.GET", k) is b("BR.GET", k) is None
        print("String TTL, conditional writes, binary responses and 12-way races passed", opts)


if __name__ == "__main__":
    check()
    with tikv() as endpoint:
        separated = split(endpoint)
        check(endpoint)
        assert separated()
