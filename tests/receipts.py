"""Successful increments have one durable result even after a lost reply."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
import time

from module import Client, valkey, encode
from regions import split
from stack import tikv, wait


def token(ms=60000):
    return str(time.time_ns() // 1000000 + ms).encode() + b":\0:\xff"


def check(pd=None):
    key = b"{r}:\0\xff"
    rid = token()
    options = [f"pd_endpoints={pd}"] if pd else ["backend=memory"]
    with ExitStack() as stack:
        ports = [stack.enter_context(valkey(*options, "cache_entries=8"))
                 for _ in range(2 if pd else 1)]
        c = stack.enter_context(Client(ports[0]))
        assert c("BR.RESULT", key, rid) is None
        for bad in (b"", b"1:", b"1:" + b"x"*65, b"+2:id"):
            assert c("BR.INCRBY", key, 1, "ID", bad).startswith("-ERR")
        assert c("BR.INCRBY", key, 1, "ID", token(90000000)).startswith("-ERR")
        assert c("BR.SET", key, 40) == "OK"
        barrier = Barrier(16, timeout=10)

        def duplicate(i):
            with Client(ports[i % len(ports)]) as writer:
                barrier.wait()
                return writer("BR.INCRBY", key, 2, "id", rid)

        with ThreadPoolExecutor(16) as pool:
            results = list(pool.map(duplicate, range(16)))
            assert results == [42]*16, results
        assert c("BR.INCRBY", key, 1, "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.GET", key) == b"42"
        assert c("BR.INCRBY", key, 1) == 43
        assert c("BR.RESULT", key, rid) == c("BR.INCRBY", key, 2, "ID", rid) == 42
        assert c("BR.GET", key) == b"43"
        assert c("BR.INCRBY", key+b"x", 7, "ID", rid) == 7
        assert c("BR.SET", key+b"y", "x") == "OK"
        assert c("BR.INCRBY", key+b"y", 1, "ID", rid).startswith("-ERR")
        assert c("BR.RESULT", key+b"y", rid) is None
        short = token(500)
        assert c("BR.INCRBY", key, 1, "ID", short) == 44
        wait(lambda: str(c("BR.RESULT", key, short)).startswith("-IDEXPIRED"))
        assert c("BR.INCRBY", key, 1, "ID", short).startswith("-IDEXPIRED")
        lost = token()
        before = c.stats()["bifrost_accepted"]
        with Client(ports[0]) as abandoned:
            abandoned.conn.sendall(encode("BR.INCRBY", key, -2, "ID", lost))
            wait(lambda: c.stats()["bifrost_accepted"] == before + 1)
        wait(lambda: c("BR.RESULT", key, lost) == 42)
    if pd:
        with valkey(*options) as port, Client(port) as c:
            assert c("BR.RESULT", key, lost) == 42
            assert c("BR.INCRBY", key, -2, "ID", lost) == 42
            assert c("BR.GET", key) == b"42"
    print("Receipts, conflicts, 16 concurrent attempts, deadlines and lost reply passed", options)


if __name__ == "__main__":
    check()
    with tikv() as endpoint:
        separated = split(endpoint)
        check(endpoint)
        assert separated()
