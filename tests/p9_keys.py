"""Whole-key contract, native comparisons and the five-type matrix."""
from p8_list import run
from p6_set import A, B, F
from stack import wait

SEED = {
    "string": ("SET", (F,)),
    "hash": ("HSET", (b"", F, F, b"")),
    "set": ("SADD", (F, b"")),
    "zset": ("ZADD", (-2.5, F, 0, b"", 0, b"a")),
    "list": ("RPUSH", (F, b"", F)),
}
KEYS = [b"{demo}" + kind.encode() + F for kind in SEED]


def put(c, name, kind, prefix="BR."):
    assert c(prefix+"DEL", name) in (0, 1)
    if kind:
        cmd, args = SEED[kind]
        assert c(prefix+cmd, name, *args) in ("OK", 2, 3)


def read(c, name, prefix="BR."):
    kind = c(prefix+"TYPE", name)
    if kind == "hash":
        items = c(prefix+"HGETALL", name)
        data = items if isinstance(items, dict) else dict(zip(items[::2], items[1::2]))
    elif kind == "set":
        data = set(c(prefix+"SMEMBERS", name))
    elif kind == "zset":
        data = c(prefix+"ZRANGE", name, 0, -1, "WITHSCORES")
    elif kind == "list":
        data = c(prefix+"LRANGE", name, 0, -1)
    elif kind == "string":
        data = c(prefix+"GET", name)
    else:
        assert kind == "none", (kind, name)
        data = None
    return kind, data


def overwrite(c, port):
    for name, kind in zip(KEYS, SEED):
        put(c, name, kind)
        assert read(c, name)[0] == kind
        assert c("BR.PEXPIRE", name, 60000) == 1
    assert c("BR.MGET", *KEYS) == [F] + [None]*4
    args = [item for key in KEYS for item in (key, key)]
    assert c("BR.MSET", *args) == "OK"
    assert c("BR.MGET", *KEYS) == KEYS
    for name in KEYS:
        assert read(c, name) == ("string", name)
        assert c("BR.PTTL", name) == -1
        assert c("BR.DEL", name) == 1


def bulk(c, port):
    for name, kind in zip(KEYS, SEED):
        put(c, name, kind)
    for cmd in ("BR.EXISTS", "BR.DEL"):
        assert c("COMMAND", "GETKEYS", cmd, A, B, A) == [A, B, A]
        assert c(cmd, A, *KEYS, "other").startswith("-CROSSSLOT")
        assert c(cmd, *([A]*17)).startswith("-ERR")
    assert c("BR.EXISTS", *KEYS, *KEYS, A) == 10
    assert c("BR.PEXPIRE", KEYS[1], 5) == 1
    wait(lambda: c("BR.EXISTS", *KEYS, *KEYS) == 8)
    assert c("BR.DEL", A, *KEYS, *KEYS) == 4
    assert c("BR.DEL", *KEYS) == c("BR.EXISTS", *KEYS) == 0
    assert all(read(c, k) == ("none", None) for k in KEYS)
    assert c("BR.SET", b"", b"") == "OK"
    assert c("BR.EXISTS", b"", b"") == 2
    assert c("BR.DEL", b"", b"") == 1


def conditional(c, port):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from module import Client

    args = (A, F, B, b"", A, b"last")
    assert c("COMMAND", "GETKEYS", "BR.MSETNX", *args) == [A, B, A]
    assert c("BR.MSETNX", *args) == c("MSETNX", *args) == 1
    assert c("BR.MGET", A, B) == c("MGET", A, B) == [b"last", b""]
    assert c("DEL", A, B) == c("BR.DEL", A, B) == 2
    for kind in SEED:
        put(c, B, kind)
        before = read(c, B)
        assert c("BR.MSETNX", *args) == 0
        assert read(c, B) == before and c("BR.EXISTS", A) == 0
        assert c("BR.PEXPIRE", B, 3) == 1
        wait(lambda: c("BR.EXISTS", B) == 0)
        assert c("BR.MSETNX", *args) == 1
        assert c("BR.PTTL", B) == -1 and c("BR.DEL", A, B) == 2
    assert c("BR.MSETNX", A, 1, "bad", 2).startswith("-CROSSSLOT")
    assert c("BR.MSETNX", A, 1, B).startswith("-ERR")
    assert c("BR.MSETNX", A, 1, B, bytes(1048577)).startswith("-ERR")
    start = Barrier(8, timeout=10)

    def race(i):
        with Client(port) as peer:
            x, y = (A, B) if i % 2 else (B, A)
            start.wait()
            return peer("BR.MSETNX", x, i, y, i)

    with ThreadPoolExecutor(8) as pool:
        replies = list(pool.map(race, range(8)))
    assert sorted(replies) == [0]*7 + [1], replies
    assert c("BR.MGET", A, B) == [str(replies.index(1)).encode()]*2
    assert c("BR.DEL", A, B) == 2


def matrix(c, commands):
    for cmd, opts in commands:
        for src in SEED:
            for dest in [None, *SEED]:
                for p in ("", "BR."):
                    put(c, A, src, p)
                    put(c, B, dest, p)
                    assert c(p+"PEXPIRE", A, 600000) == 1
                    if dest:
                        assert c(p+"PEXPIRE", B, 120000) == 1
                before = read(c, A)
                expected = c(cmd, A, B, *opts)
                actual = c("BR."+cmd, A, B, *opts)
                assert actual == expected, (src, dest, cmd, opts, expected, actual)
                for name in (A, B):
                    assert read(c, name) == read(c, name, ""), (src, dest, cmd, name)
                ttl = c("BR.PTTL", B)
                if actual == 0:
                    assert 0 < ttl <= 120000 and read(c, A) == before
                else:
                    assert 500000 < ttl <= 600000 and read(c, B) == before
                if cmd == "COPY" and actual:
                    assert c("BR.DEL", A) == 1
                    put(c, A, "string")
                    assert read(c, B) == before
        assert c("COMMAND", "GETKEYS", "BR."+cmd, A, B, *opts) == [A, B]
        assert c("BR."+cmd, A, "other", *opts).startswith("-CROSSSLOT")
        for state in (None, "list"):
            for p in ("", "BR."):
                put(c, A, state, p)
            for dest in (A, B):
                assert c("BR."+cmd, A, dest, *opts) == c(cmd, A, dest, *opts)
                assert all(read(c, k) == read(c, k, "") for k in (A, B))
    for p in ("", "BR."):
        c(p+"DEL", A, B)


def rename(c, port):
    matrix(c, [("RENAME", ()), ("RENAMENX", ())])
    for kind in SEED:
        put(c, A, kind)
        put(c, B, "hash")
        assert c("BR.PEXPIRE", B, 3) == 1
        wait(lambda: c("BR.EXISTS", B) == 0)
        assert c("BR.RENAMENX", A, B) == 1
        assert c("BR.PTTL", B) == -1 and read(c, B)[0] == kind
        assert c("BR.DEL", B) == 1


def copy(c, port):
    matrix(c, [("COPY", ()), ("COPY", ("REPLACE",))])
    for kind in SEED:
        put(c, A, kind)
        original = read(c, A)
        assert c("BR.COPY", A, B) == 1
        assert c("BR.PTTL", B) == -1
        cmd, args = {"string": ("SET", (1,)), "hash": ("HSET", (F, "new")),
                     "set": ("SREM", (F,)), "zset": ("ZINCRBY", (2, F)),
                     "list": ("LPOP", ())}[kind]
        c("BR."+cmd, A, *args)
        assert read(c, A) != original and read(c, B) == original
        assert c("BR.PEXPIRE", A, 3) == 1
        wait(lambda: c("BR.EXISTS", A) == 0)
        assert read(c, B) == original
        assert c("BR.COPY", B, A) == 1
        assert c("BR.DEL", B) == 1 and read(c, A) == original
    assert c("BR.COPY", A, B, "DB", 0).startswith("-ERR")
    assert c("BR.DEL", A) == 1


if __name__ == "__main__":
    run(overwrite, bulk, conditional, rename, copy)
