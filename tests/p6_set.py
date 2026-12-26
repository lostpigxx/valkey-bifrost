"""Binary sets against native Valkey servers with independent BR. backends."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client, valkey
from regions import split
from stack import tikv, wait

K, A, B = b"{demo}set\0\xff", b"{demo}a", b"{demo}b"
F = b"\x00\xff"


def basic(c, port):
    assert c("BR.SCARD", K) == c("BR.SISMEMBER", K, F) == 0
    assert c("BR.SADD", K, "", F, F, b"1", b"01") == 4
    assert c("BR.TYPE", K) == "set" and c("BR.SADD", K, F) == 0
    assert c("BR.SISMEMBER", K, "") == c("BR.SISMEMBER", K, F) == 1
    assert c("BR.SREM", K, F, F, "missing") == 1
    assert c("BR.SADD", K, "extra", b"x"*1025).startswith("-ERR")
    assert c("BR.SADD", K, *range(17)).startswith("-ERR")
    assert c("BR.SCARD", K) == 3
    assert c("BR.SREM", K, "", "1", "01") == 3 and c("BR.TYPE", K) == "none"
    for command in ("BR.SADD", "BR.SREM"):
        start = Barrier(12, timeout=15)

        def worker(i):
            with Client(port) as peer:
                start.wait()
                return peer(command, K, F, i, i)

        with ThreadPoolExecutor(12) as pool:
            assert sorted(pool.map(worker, range(12))) == [1]*11 + [2]
        assert c("BR.SCARD", K) == (13 if command == "BR.SADD" else 0)
    for i in range(0, 1024, 16):
        assert c("BR.SADD", K, *range(i, i+16)) == 16
    assert c("BR.SADD", K, 1, "extra").startswith("-ERR")
    assert c("BR.SCARD", K) == 1024 and c("BR.SISMEMBER", K, "extra") == 0
    assert c("BR.SREM", K, 1) == c("BR.SADD", K, b"x"*1024) == 1
    assert c("BR.DEL", K) == 1


def check(backend):
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        basic(c, port)
        print("Set checks passed", backend, flush=True)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
