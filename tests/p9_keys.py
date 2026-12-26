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


if __name__ == "__main__":
    run(overwrite, bulk)
