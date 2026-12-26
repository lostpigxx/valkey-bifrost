"""Hash protocol, binary keys and whole-object lifecycle on both backends."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client, valkey
from receipts import token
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


def increment(c):
    rid = token()
    assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 2
    assert c("BR.RESULT", K, rid) == 2
    assert c("BR.HINCRBY", K, F, 4) == 6
    assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 2
    assert c("BR.HGET", K, F) == b"6"
    assert c("BR.HINCRBY", K, "", 2, "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.HINCRBY", K, F, 3, "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.INCRBY", K, 2, "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.HSET", K, "max", 2**63-1, "bad", "01") == 2
    bad = token() + b"bad"
    assert c("BR.HINCRBY", K, "max", 1, "ID", bad).startswith("-ERR")
    assert c("BR.HINCRBY", K, "bad", 1, "ID", bad).startswith("-ERR")
    assert c("BR.RESULT", K, bad) is None
    assert c("BR.HMGET", K, "max", "bad") == [str(2**63-1).encode(), b"01"]
    assert c("BR.HDEL", K, F, "max", "bad") == 3
    assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 2 and c("BR.TYPE", K) == "none"
    short = token(500)
    assert c("BR.HINCRBY", K, "", -1, "ID", short) == -1
    wait(lambda: str(c("BR.RESULT", K, short)).startswith("-IDEXPIRED"))
    assert c("BR.HINCRBY", K, "", -1, "ID", short).startswith("-IDEXPIRED")
    assert c("BR.HDEL", K, "") == 1


def lifetime(c):
    assert c("BR.HSET", K, "old", 7) == 1
    assert c("BR.EXISTS", K) == 1 and c("BR.TTL", K) == -1
    for op, tail in (("GET", []), ("GETDEL", []), ("GETEX", ["PX", 1]),
                     ("INCR", []), ("DECR", []), ("INCRBY", [7])):
        assert c("BR."+op, K, *tail).startswith("-WRONGTYPE")
    assert c("BR.HGET", K, "old") == b"7" and c("BR.PTTL", K) == -1
    assert c("BR.SET", K, 22, "NX") is None
    assert c("BR.EXPIRE", K, 100) == 1
    assert c("BR.HINCRBY", K, "old", 3) == 10
    assert 0 < c("BR.PTTL", K) <= 100000
    assert c("BR.PERSIST", K) == 1 and c("BR.PERSIST", K) == 0
    assert c("BR.PEXPIRE", K, 500) == 1 and c("BR.HSET", K, "", 1) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    assert c("BR.HGET", K, "old") is None and c("BR.GET", K) is None
    assert c("BR.EXISTS", K) == 0 and c("BR.PTTL", K) == -2
    assert c("BR.HSETNX", K, "fresh", 1) == 1
    assert c("BR.HGETALL", K) == [b"fresh", b"1"]
    assert c("BR.EXPIRE", K, 60) == 1
    assert c("BR.SET", K, 42, "XX", "KEEPTTL") == "OK"
    assert c("BR.GET", K) == b"42" and c("BR.PTTL", K) > 0
    assert c("BR.DEL", K) == 1
    assert c("BR.HSET", K, "a", 1) == 1
    assert c("BR.MGET", K, K) == [None, None]
    assert c("BR.MSET", K, 1, "{demo}y", 3) == "OK"
    assert c("BR.TYPE", K) == "string" and c("BR.DEL", K) == 1
    for op in (("BR.DEL", K), ("BR.PEXPIRE", K, 0)):
        assert c("BR.HSET", K, "x", 0) == 1
        assert c("BR.HLEN", K) == 1 and c(*op) == 1
        assert c("BR.TYPE", K) == "none"
    assert c("BR.HSET", K, "old", 9) == 1 and c("BR.EXPIRE", K, 1) == 1
    wait(lambda: c("BR.GET", K) is None if c("BR.PTTL", K) == -2 else False)
    assert c("BR.INCR", K) == 1 and c("BR.DEL", K) == 1


def scan(c):
    assert c("BR.HSCAN", K, 0) == [b"0", []]
    pairs = {b"": b"", b"\0": b"\xff", F: b"3", b"a1": b"4", b"a2": b"5"}
    assert c("BR.HSET", K, *(v for item in pairs.items() for v in item)) == len(pairs)
    cursor, got = b"0", []
    for _ in range(4):
        cursor, page = c("BR.HSCAN", K, cursor, "COUNT", 2)
        got += page
        if cursor == b"0":
            break
    assert cursor == b"0" and got == [v for item in sorted(pairs.items()) for v in item]
    assert c("BR.HSCAN", K, 0, "MATCH", b"a[1-3]", "NOVALUES") == [b"0", [b"a1", b"a2"]]
    assert c("BR.HSCAN", K, 0, "COUNT", 0).startswith("-ERR")
    cursor, _ = c("BR.HSCAN", K, 0, "COUNT", 1)
    assert c("BR.HSET", K, "a1", 7) == 0
    assert c("BR.HSCAN", K, cursor).startswith("-STALECURSOR")
    cursor, _ = c("BR.HSCAN", K, 0, "COUNT", 1)
    assert c("BR.DEL", K) == 1
    assert c("BR.HSET", K, F, 1, "x", 2) == 2
    assert c("BR.HSCAN", K, cursor).startswith("-STALECURSOR")
    assert c("BR.DEL", K) == 1


def capacity(c):
    for base in range(0, 1024, 16):
        pairs = [v for i in range(base, base+16) for v in (i, i)]
        assert c("BR.HSET", K, *pairs) == 16
    assert c("BR.HLEN", K) == 1024
    assert c("BR.HSET", K, 0, 8, "extra", 9).startswith("-ERR")
    assert c("BR.HGET", K, 0) == b"0"
    assert c("BR.HINCRBY", K, 0, 1) == 1
    assert len(c("BR.HGETALL", K)) == 2048
    assert c("BR.HDEL", K, 0) == 1
    assert c("BR.HSET", K, b"a"*1024, 1) == 1
    assert c("BR.DEL", K) == 1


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
        increment(c)
        rid = token() + b"-race"
        start = Barrier(12, timeout=15)

        def add(i):
            with Client(port) as peer:
                start.wait()
                assert peer("BR.HINCRBY", K, F, 5, "ID", rid) == 5
                return peer("BR.HINCRBY", K, F, 1)

        with ThreadPoolExecutor(12) as pool:
            assert sorted(pool.map(add, range(12))) == list(range(6, 18))
        assert c("BR.HLEN", K) == 1 and c("BR.HGET", K, F) == b"17"
        assert c("BR.HDEL", K, F) == 1
        lifetime(c)
        scan(c)
        capacity(c)
        print("Hash checks passed", backend)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
