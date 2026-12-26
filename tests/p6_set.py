"""Binary sets against native Valkey servers with independent BR. backends."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client, valkey
from regions import split
from receipts import token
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
    assert c("BR.SADD", A, F) == 1
    assert c("BR.SUNIONSTORE", A, K, A).startswith("-ERR")
    assert c("BR.SMEMBERS", A) == [F] and c("BR.SCARD", K) == 1024
    assert c("BR.SUNIONSTORE", B, K) == 1024 and c("BR.SCARD", B) == 1024
    assert c("BR.DEL", B) == 1
    assert c("BR.SMOVE", A, K, F).startswith("-ERR")
    assert c("BR.SISMEMBER", A, F) == 1 and c("BR.SISMEMBER", K, F) == 0
    assert c("BR.DEL", A) == 1
    assert c("BR.SREM", K, 1) == c("BR.SADD", K, b"x"*1024) == 1
    assert c("BR.DEL", K) == 1


def enumeration(c, port):
    assert c("BR.SSCAN", K, 0) == [b"0", []]
    members = {F, b"", b"a1", b"a2", b"*", b"\xff"}
    assert c("BR.SADD", K, *members) == len(members)
    assert c("BR.SMISMEMBER", K, F, "z", F, "") == [1, 0, 1, 1]
    assert c("BR.SMEMBERS", K) == sorted(members)
    assert c("HELLO", 3)
    assert c("BR.SMEMBERS", K) == members
    assert c("BR.SMISMEMBER", K, "z", F) == [0, 1]
    cursor, items = 0, []
    for _ in range(8):
        cursor, page = c("BR.SSCAN", K, cursor, "COUNT", 2)
        items += page
        if cursor == b"0":
            break
    assert cursor == b"0" and items == sorted(members)
    assert c("BR.SSCAN", K, 0, "MATCH", b"a[1-2]") == [b"0", [b"a1", b"a2"]]
    assert c("BR.SSCAN", K, 0, "MATCH", b"\0?") == [b"0", [F]]
    assert c("BR.SSCAN", K, 0, "MATCH", br"\*") == [b"0", [b"*"]]
    for extra in [("NOVALUES",), ("COUNT", 0), ("MATCH", b"[")]:
        assert c("BR.SSCAN", K, 0, *extra).startswith("-ERR")
    cursor, empty = c("BR.SSCAN", K, 0, "MATCH", "z*", "COUNT", 1)
    assert not empty and cursor != b"0"
    with Client(port) as peer:
        assert peer("BR.SREM", K, F) == 1
    assert c("BR.SSCAN", K, cursor).startswith("-STALECURSOR")
    assert c("HELLO", 2)
    assert c("BR.DEL", K) == 1
    assert c("BR.SADD", K, "x", "y") == 2
    assert c("BR.SSCAN", K, cursor).startswith("-STALECURSOR")
    assert c("BR.DEL", K) == 1


def algebra(c, port):
    assert c("BR.SADD", A, F, "", "a", 1) == 4
    assert c("BR.SADD", B, F, "", "b") == 3
    assert c("COMMAND", "GETKEYS", "BR.SINTERCARD", 2, A, B, "LIMIT", 1) == [A, B]
    for proto in (3, 2):
        assert c("HELLO", proto)
        assert set(c("BR.SUNION", A, B, A, K)) == {F, b"", b"a", b"b", b"1"}
        assert set(c("BR.SINTER", B, A, A)) == {F, b""}
        assert set(c("BR.SDIFF", A, B, B)) == {b"a", b"1"}
        assert not c("BR.SDIFF", A, A)
        assert c("BR.SINTERCARD", 3, A, A, B) == 2
        assert c("BR.SINTERCARD", 2, B, A, "LIMIT", 0) == 2
        assert c("BR.SINTERCARD", 2, B, A, "limit", 1) == 1
        assert c("BR.SINTERCARD", 2, K, B) == 0
    for args in ((0, A), (2, A), (1, A, "LIMIT", -1), (1, A, B), (17, *[A]*17)):
        assert c("BR.SINTERCARD", *args).startswith("-ERR")
    for op in ("BR.SUNION", "BR.SINTER", "BR.SDIFF", "BR.SINTERCARD"):
        extra = (2,) if op.endswith("CARD") else ()
        assert c(op, *extra, A, "other").startswith("-CROSSSLOT")
        assert c("BR.SET", K, 1) == "OK"
        assert c(op, *extra, A, K).startswith("-WRONGTYPE")
        assert c("BR.DEL", K) == 1
    assert c("BR.DEL", A) == c("BR.DEL", B) == 1
    start = Barrier(2, timeout=15)

    def race(write):
        with Client(port) as peer:
            start.wait()
            for i in range(60):
                if write:
                    assert peer("BR.SREM" if i % 2 else "BR.SADD", A, 1, 2) == 2
                else:
                    assert peer("BR.SUNION", A, B, A) in ([], [b"1", b"2"])

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(race, [True, False]))


def collision():
    def stripe(k):
        n = 0xc5
        for b in k:
            n = ((n ^ b) * 0x93) & 255
        return n
    return next(k for i in range(5000) if stripe(k := A+str(i).encode()) == stripe(A))


def move(c, port):
    assert c("COMMAND", "GETKEYS", "BR.SMOVE", A, B, F) == [A, B]
    assert c("BR.SMOVE", A, "other", F).startswith("-CROSSSLOT")
    assert c("BR.SET", B, 9) == "OK" and c("BR.SMOVE", A, B, F) == 0
    assert c("BR.SADD", A, F, "") == 2
    assert c("BR.SMOVE", A, A, F) == 1 and c("BR.SMOVE", A, A, 8) == 0
    assert c("BR.SMOVE", A, B, 8).startswith("-WRONGTYPE")
    assert c("BR.SMOVE", A, B, F).startswith("-WRONGTYPE")
    assert c("BR.DEL", B) == c("BR.SADD", B, F) == 1
    assert c("BR.EXPIRE", B, 300) == 1
    assert c("BR.SMOVE", A, B, F) == 1 and c("BR.SCARD", B) == 1
    assert c("BR.SMOVE", A, B, "") == 1 and c("BR.TYPE", A) == "none"
    assert c("BR.PTTL", B) > 0 and c("BR.DEL", B) == 1
    assert c("BR.SADD", A, F) == 1
    colliding = collision()
    assert c("BR.SMOVE", A, colliding, F) == c("BR.SMOVE", colliding, A, F) == 1
    start = Barrier(12, timeout=15)

    def compete(i):
        with Client(port) as peer:
            start.wait()
            return peer("BR.SMOVE", A, B, F)

    with ThreadPoolExecutor(12) as pool:
        assert sorted(pool.map(compete, range(12))) == [0]*11 + [1]
    start = Barrier(2, timeout=15)

    def race(write):
        with Client(port) as peer:
            start.wait()
            for i in range(48):
                if write:
                    src, dst = (A, B) if i % 2 else (B, A)
                    assert peer("BR.SMOVE", src, dst, F) == 1
                else:
                    assert peer("BR.SUNION", A, B) == [F]
                    assert peer("BR.SINTERCARD", 2, A, B) == 0

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(race, (True, False)))
    assert c("BR.SCARD", A) == 0 and c("BR.SMEMBERS", B) == [F]
    assert c("BR.DEL", B) == 1


def store(c, port):
    assert c("BR.SADD", A, F, "a") == 2
    assert c("BR.SADD", B, F, "b") == 2
    assert c("BR.EXPIRE", A, 300) == 1
    for op in ("BR.SUNIONSTORE", "BR.SINTERSTORE", "BR.SDIFFSTORE"):
        assert c("COMMAND", "GETKEYS", op, K, A, B) == [K, A, B]
        assert c(op, K, A, "other").startswith("-CROSSSLOT")
        assert c("BR.SET", K, 9) == "OK"
        assert c(op, K, A, K).startswith("-WRONGTYPE")
        assert c("BR.GET", K) == b"9"
    assert c("BR.SUNIONSTORE", K, A, A, B) == 3
    assert set(c("BR.SMEMBERS", K)) == {F, b"a", b"b"}
    assert c("BR.SINTERSTORE", K, A, K, B) == 1
    assert c("BR.SMEMBERS", K) == [F]
    assert c("BR.SDIFFSTORE", K, A, K) == 1 and c("BR.SMEMBERS", K) == [b"a"]
    assert c("BR.SDIFFSTORE", K, K, K) == 0 and c("BR.TYPE", K) == "none"
    assert c("BR.HSET", K, F, 1) == 1 and c("BR.SINTERSTORE", K, B, A) == 1
    assert c("BR.SMEMBERS", K) == [F] and c("BR.PTTL", A) > 0
    assert c("BR.SINTERSTORE", A, A, B) == 1 and c("BR.PTTL", A) == -1
    assert c("BR.SDIFFSTORE", A, B, A) == 1 and c("BR.SMEMBERS", A) == [b"b"]
    assert c("BR.DEL", B) == c("BR.DEL", A) == 1
    assert c("BR.SADD", A, 1, 2) == c("BR.SADD", B, 3, 4) == 2
    assert c("BR.SUNIONSTORE", K, A) == 2
    start = Barrier(2, timeout=15)

    def race(write):
        with Client(port) as peer:
            start.wait()
            for i in range(32):
                if write:
                    assert peer("BR.SUNIONSTORE", K, A if i % 2 else B) == 2
                else:
                    assert peer("BR.SMEMBERS", K) in ([b"1", b"2"], [b"3", b"4"])

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(race, (True, False)))
    for name in (A, B, K):
        assert c("BR.DEL", name) == 1


def lifetime(c):
    assert c("BR.SET", K, b"BFS\x01") == "OK"
    assert c("BR.TYPE", K) == "string" and c("BR.GET", K) == b"BFS\x01"
    for action in ("BR.SADD", "BR.SREM", "BR.SISMEMBER"):
        assert c(action, K, "").startswith("-WRONGTYPE")
    assert c("BR.DEL", K) == 1
    assert c("BR.SADD", K, F, "") == 2
    for m, exists in ((F, 1), ("neg", 0)):
        assert c("BR.SISMEMBER", K, m) == c("BR.SISMEMBER", K, m) == exists
    assert c.stats()["bifrost_cache_hits"] >= 2
    assert c("BR.SADD", K, "neg") == c("BR.SISMEMBER", K, "neg") == 1
    assert c("BR.SREM", K, F) == 1 and c("BR.SISMEMBER", K, F) == 0
    assert c("BR.SADD", K, F) == 1
    for args in [("GET",), ("INCR",), ("HGET", F), ("HSET", F, 1), ("HGETALL",),
                 ("HINCRBY", F, 1), ("GETDEL",), ("GETEX", "PX", 10)]:
        assert c("BR."+args[0], K, *args[1:]).startswith("-WRONGTYPE")
    assert c("BR.MGET", K, K) == [None, None]
    assert c("BR.SET", K, 2, "NX") is None
    assert c("BR.EXPIRE", K, 300) == 1 and c("BR.TTL", K) > 0
    assert c("BR.SREM", K, "neg") == 1 and c("BR.PTTL", K) > 0
    assert c("BR.PERSIST", K) == 1 and c("BR.PTTL", K) == -1
    assert c("BR.PEXPIRE", K, 500) == 1
    wait(lambda: c("BR.SISMEMBER", K, F) == 0)
    assert c("BR.TYPE", K) == "none" and c("BR.EXISTS", K) == 0
    assert c("BR.HSET", K, F, "new") == 1 and c("BR.HGETALL", K) == [F, b"new"]
    assert c("BR.SADD", K, F).startswith("-WRONGTYPE")
    assert c("BR.PEXPIRE", K, 500) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    assert c("BR.SADD", K, F) == 1 and c("BR.SMEMBERS", K) == [F]
    assert c("BR.PTTL", K) == -1 and c("BR.EXPIRE", K, 60) == 1
    assert c("BR.SET", K, 42, "XX", "KEEPTTL") == "OK"
    assert c("BR.PTTL", K) > 0 and c("BR.GET", K) == b"42"
    assert c("BR.DEL", K) == c("BR.SADD", K, "") == 1
    assert c("BR.EXPIRE", K, 0) == 1 and c("BR.EXISTS", K) == 0
    assert c("BR.SADD", K, F) == 1 and c("BR.MSET", K, "s", A, 1) == "OK"
    assert c("BR.MGET", A, K) == [b"1", b"s"]
    assert c("BR.DEL", A) == c("BR.DEL", K) == 1


def results(c, port):
    zero, rid = token(300000)+b"0", token(300000)+b"1"
    assert c("BR.SMOVE", A, K, F, "ID", zero) == 0
    assert c("BR.SADD", A, F) == 1
    assert c("BR.SMOVE", A, K, F, "ID", zero) == c("BR.RESULT", A, zero) == 0
    assert c("BR.SISMEMBER", A, F) == 1
    assert c("BR.SET", B, 7) == "OK"
    assert c("BR.SMOVE", A, B, F, "ID", rid).startswith("-WRONGTYPE")
    assert c("BR.RESULT", A, rid) is None and c("BR.DEL", B) == 1
    command = ("BR.SMOVE", A, B, F, "ID", rid)
    start = Barrier(12, timeout=15)

    def duplicate(i):
        with Client(port) as peer:
            start.wait()
            return peer(*command)

    with ThreadPoolExecutor(12) as pool:
        assert list(pool.map(duplicate, range(12))) == [1]*12
    assert c("BR.RESULT", A, rid) == 1 and c("BR.RESULT", B, rid) is None
    assert c("BR.SMEMBERS", B) == [F] and c("BR.SCARD", A) == 0
    for args in [("SMOVE", A, B, ""), ("SMOVE", A, K, F), ("INCRBY", A, 0), ("HINCRBY", A, F, 0)]:
        assert c("BR."+args[0], *args[1:], "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.SET", A, "new") == "OK" and c("BR.DEL", B) == 1
    assert c(*command) == 1 and c("BR.GET", A) == b"new" and c("BR.TYPE", B) == "none"
    assert c("BR.DEL", A) == 1
    short = token(500)
    assert c("BR.SMOVE", A, B, "", "ID", short) == 0
    wait(lambda: str(c("BR.RESULT", A, short)).startswith("-IDEXPIRED"))
    assert c("BR.SMOVE", A, B, "", "ID", short).startswith("-IDEXPIRED")


def check(backend):
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        basic(c, port)
        enumeration(c, port)
        algebra(c, port)
        move(c, port)
        store(c, port)
        lifetime(c)
        results(c, port)
        print("Set checks passed", backend, flush=True)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
