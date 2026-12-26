"""Same-slot atomic writes and snapshot reads, without using external databases."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier

from faults import same_lane
from module import Client, encode, valkey
from regions import split
from stack import tikv, wait


def check(pd=None):
    with ExitStack() as stack:
        opts = [f"pd_endpoints={pd}"] if pd else ["backend=memory"]
        ports = [stack.enter_context(valkey(*opts, "cache_entries=32"))
                 for _ in range(2 if pd else 1)]
        c, d = [stack.enter_context(Client(p)) for p in (ports[0], ports[-1])]
        assert d("HELLO", 3)[b"proto"] == 3
        a, b, missing = b"{same}\xff", b"b{same}\0", b"{same}"
        assert c("COMMAND", "GETKEYS", "BR.MSET", a, "x", b, "y") == [a, b]
        assert c("COMMAND", "GETKEYS", "BR.MGET", b, a) == [b, a]
        assert c("BR.MGET", a, b) == [None, None]
        assert c("BR.SET", a, 5, "EX", 60) == "OK"
        assert d("BR.GET", a) == d("BR.GET", a) == b"5"
        assert c("BR.MSET", a, 7, b, b"", a, b"\0\xff") == "OK"
        assert d("BR.MGET", b, a, missing, a) == [b"", b"\0\xff", None, b"\0\xff"]
        assert d("BR.GET", a) == b"\0\xff"
        assert d("BR.PTTL", a) == -1
        assert c("BR.MSET", a, "partial", "other", 10).startswith("-CROSSSLOT")
        assert c("BR.MGET", a, "other").startswith("-CROSSSLOT")
        assert c("BR.MSET", a, "partial", b).startswith("-ERR")
        assert c("BR.MSET", a, "partial", b, bytes(1048577)).startswith("-ERR")
        assert c("BR.MGET", *([a]*17)).startswith("-ERR")
        assert c("BR.MGET", a, b) == [b"\0\xff", b""]
        assert c("BR.GET", "other") is None
        assert c("BR.PEXPIRE", b, 50) == 1
        wait(lambda: d("BR.MGET", b, a) == [None, b"\0\xff"])
        x, y = same_lane(1), same_lane(2)
        assert c("BR.MSET", x, 1, y, 2, x, 3) == "OK"
        assert d("BR.MGET", x, y) == [b"3", b"2"]
        assert c("BR.MSET", a, 0, b, 0) == "OK"
        barrier = Barrier(4, timeout=10)

        def run(i):
            with Client(ports[i % len(ports)]) as worker:
                barrier.wait()
                for n in range(1, 81):
                    if i < 2:
                        keys = (a, b) if i == 0 else (b, a)
                        number = n + 100 * i
                        reply = worker("BR.MSET", keys[0], number, keys[1], number)
                        assert reply == "OK", reply
                    else:
                        items = worker("BR.MGET", a, b, a)
                        assert isinstance(items, list) and items[0] == items[1] == items[2], items
                        assert items[0] is not None

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(run, range(4)))
        assert c("BR.GET", a) == d("BR.GET", b) in (b"80", b"180")
        initial = c.stats()["bifrost_accepted"]
        with Client(ports[0]) as lost:
            lost.conn.sendall(encode("BR.MSET", a, "final", b, "final"))
            wait(lambda: c.stats()["bifrost_accepted"] == initial + 1)
        wait(lambda: c.stats()["bifrost_inflight"] == 0)
        assert d("BR.MGET", a, b) == [b"final", b"final"]
        print("160 atomic writes, 160 snapshots, duplicates, cross-slot and error checks passed", opts)


if __name__ == "__main__":
    check()
    with tikv() as endpoint:
        separated = split(endpoint)
        check(endpoint)
        assert separated()
