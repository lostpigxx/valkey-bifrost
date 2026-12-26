"""Hash protocol, binary keys and whole-object lifecycle on both backends."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client, valkey
from regions import split
from stack import tikv, wait

K = b"{demo}hash\0\xff"
F = b"\xff\0"


def types(c):
    assert c("BR.TYPE", K) == "none"
    assert c("BR.SET", K, b"BFH\x01", "PX", 500) == "OK"
    assert c("BR.TYPE", K) == "string" and c("BR.GET", K) == b"BFH\x01"
    wait(lambda: c("BR.TYPE", K) == "none")
    assert c("BR.SET", K, b"") == "OK"
    assert c("BR.TYPE", K) == "string"
    assert c("BR.DEL", K) == 1


def basic(c):
    assert c("BR.HLEN", K) == 0 and c("BR.HGET", K, F) is None
    assert c("BR.HSET", K, F, b"a\0b") == 1
    assert c("BR.TYPE", K) == "hash"
    assert c("BR.HSTRLEN", K, F) == 3 and c("BR.HGET", K, F) == b"a\0b"
    assert c("BR.HSETNX", K, F, 3) == 0 and c("BR.HSETNX", K, b"", b"") == 1
    assert c("BR.HGET", K, "") == b"" and c("BR.HEXISTS", K, "") == 1
    assert c("BR.HSET", K, F, b"\xff") == 0 and c("BR.HLEN", K) == 2
    assert c("BR.HGET", K, F) == b"\xff"
    assert c("BR.HDEL", K, F) == 1 and c("BR.HDEL", K, F) == 0
    assert c("BR.HLEN", K) == 1 and c("BR.HDEL", K, "") == 1
    assert c("BR.TYPE", K) == "none"
    assert c("BR.HSET", K, b"f"*1025, 0).startswith("-ERR")
    assert c("BR.SET", K, 3) == "OK"
    assert c("BR.HGET", K, F).startswith("-WRONGTYPE")
    assert c("BR.HSET", K, F, 1).startswith("-WRONGTYPE")
    assert c("BR.GET", K) == b"3" and c("BR.DEL", K) == 1


def multi(c):
    assert c("BR.HGETALL", K) == []
    assert c("BR.HSET", K, F, b"", F, 1, "", b"", b"\0", 3) == 3
    assert c("BR.HMGET", K, F, F, "x", "", b"\0") == [b"1", b"1", None, b"", b"3"]
    assert c("BR.HGETALL", K) == [b"", b"", b"\0", b"3", F, b"1"]
    assert c("BR.HKEYS", K) == [b"", b"\0", F]
    assert c("BR.HVALS", K) == [b"", b"3", b"1"]
    assert c("BR.HSET", K, F, 8, "x").startswith("-ERR")
    assert c("BR.HSET", K, F, 8, "x", b"x"*(1+2**20)).startswith("-ERR")
    assert c("BR.HSETNX", K, "a", 2, "b", 3).startswith("-ERR")
    assert c("BR.HGET", K, F) == b"1"
    assert c("HELLO", 3)[b"proto"] == 3
    assert c("BR.HGETALL", K) == {b"": b"", b"\0": b"3", F: b"1"}
    assert c("BR.HDEL", K, "", F, "", b"\0") == 3
    assert c("BR.HGETALL", K) == {}
    assert c("HELLO", 2)
    fields = [str(i) for i in range(16)]
    assert c("BR.HSET", K, *(x for f in fields for x in (f, f))) == 16
    assert c("BR.HDEL", K, *fields) == 16
    large = b"x" * (2**20)
    assert c("BR.HSET", K, "a", large, "b", large, "c", large) == 3
    assert c("BR.HSET", K, "flag", 1, "d", large).startswith("-ERR")
    assert c("BR.HLEN", K) == 3 and c("BR.HGET", K, "flag") is None
    assert c("BR.HDEL", K, "a", "b", "c") == 3


def check(backend):
    with valkey(backend, "cache_entries=16") as port, Client(port) as c:
        types(c)
        basic(c)
        multi(c)
        assert c("BR.HSET", K, "a", 0, "b", 0) == 2
        barrier = Barrier(2, timeout=15)

        def pairs(writer):
            with Client(port) as peer:
                barrier.wait()
                for n in range(1, 81):
                    if writer:
                        assert peer("BR.HSET", K, "b", n, "a", n) == 0
                    else:
                        x, y = peer("BR.HMGET", K, "a", "b")
                        assert x == y and int(x) in range(81)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(pairs, (True, False)))
        assert c("BR.HMGET", K, "a", "b") == [b"80"]*2
        assert c("BR.HDEL", K, "a", "b") == 2
        print("Hash checks passed", backend)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
