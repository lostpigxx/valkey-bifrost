"""Values, missing keys and type changes must all agree with their versions."""
from faults import same_lane
from module import Client, valkey
from p9_keys import A, B, F, SEED, put, run, wait
from receipts import token


def version(c, key=A):
    reply = c("BR.VERSION", key)
    assert isinstance(reply, list) and len(reply) == 2 and isinstance(reply[1], bytes), reply
    return reply[1]


def reads(c, port):
    for proto in (2, 3):
        assert c("HELLO", proto)
        for k in (b"", F, b"x"*4096):
            put(c, k, None)
            empty = version(c, k)
            assert c("BR.GETV", k) == [None, empty] and c("BR.HGETV", k, F) == [None, empty]
            assert c("BR.SET", k, b"") == "OK"
            full = version(c, k)
            assert full != empty and c("BR.GETV", k) == [b"", full]
            assert c("BR.DEL", k) == 1 and version(c, k) not in (empty, full)
        put(c, A, "string")
        put(c, B, None)
        assert c("BR.MGETV", A, B, A) == [c("BR.GETV", k) for k in (A, B, A)]
        assert c("COMMAND", "GETKEYS", "BR.MGETV", A, B, A) == [A, B, A]
        assert c("BR.MGETV", A, "bad").startswith("-CROSSSLOT")
        assert c("BR.MGETV", *([A]*17)).startswith("-ERR")
        put(c, B, "hash")
        assert c("BR.MGETV", A, B).startswith("-WRONGTYPE")
        assert c("BR.HGETV", A, F).startswith("-WRONGTYPE")
        v = version(c, B)
        assert c("BR.HGETV", B, F) == [b"", v] and c("BR.HGETV", B, "absent") == [None, v]
        assert c("BR.HSET", B, "other", 1) == 1 and version(c, B) != v
    assert c("HELLO", 2)


def matrix(c, port):
    edits = {"string": ("SET", F), "hash": ("HSET", F, F), "set": ("SADD", "x"),
             "zset": ("ZINCRBY", 1, F), "list": ("LPUSH", F)}
    for kind in SEED:
        put(c, A, kind)
        old = version(c)
        assert c("BR.VERSION", A) == [kind, old]
        cmd, *args = edits[kind]
        c("BR."+cmd, A, *args)
        changed = version(c)
        assert old != changed
        assert c("BR.PEXPIRE", A, 300000) == 1 and version(c) != changed
        before = version(c)
        assert c("BR.PERSIST", A) == 1 and version(c) != before
        original = version(c)
        assert c("BR.COPY", A, B, "REPLACE", "ID", token()+kind.encode()) == 1
        assert version(c) == original
        copy = version(c, B)
        assert c("BR.RENAME", A, B) == "OK"
        assert version(c) != original and version(c, B) != copy
        assert c("BR.PEXPIRE", B, 60) == 1
        live = version(c, B)
        wait(lambda: c("BR.TYPE", B) == "none")
        assert version(c, B) != live
    x, y = same_lane(1), same_lane(2)
    assert c("BR.MSET", x, "v", y, "v") == "OK"
    seen = c("BR.GETV", x)
    assert c("BR.SET", y, "other") == "OK"
    assert c("BR.GETV", x) == seen
    assert c("BR.SET", x, 1, "NX") is None and c("BR.GETV", x) == seen


if __name__ == "__main__":
    run(reads, matrix)
    with valkey("backend=memory") as p, Client(p) as a:
        v = version(a)
    with valkey("backend=memory") as p, Client(p) as b:
        assert version(b) != v
