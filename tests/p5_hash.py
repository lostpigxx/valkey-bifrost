"""Hash protocol, binary keys and whole-object lifecycle on both backends."""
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


def check(backend):
    with valkey(backend, "cache_entries=16") as port, Client(port) as c:
        types(c)
        basic(c)
        print("Hash checks passed", backend)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
