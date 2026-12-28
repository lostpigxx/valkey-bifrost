"""Raw RESP across all write families. The marker and every V1 must agree."""
from dataclasses import replace
from secrets import token_hex
import sys

from module import ROOT, Client, valkey
from regions import split
from stack import tikv

sys.path.insert(0, str(ROOT/"clients/python"))
from bifrost_dataset import Stamp
from receipts import token


def rid():
    return token(600000)+token_hex(8).encode()


def apply(*terms, request=None):
    return ("BR.APPLYV", len(terms), *(v for t in terms for v in t), "ID", request or rid())


def reject(c, cmd):
    reply = c(*cmd)
    assert isinstance(reply, str) and reply.startswith("-PROTECTED "), (cmd[0], reply)


def exercise(c, other):
    prefix = b"{bfq20:00ff}:"
    key, marker, outside = prefix+b"data:\0\xff", prefix+b"dataset18", b"plain"+prefix
    assert c("BR.SET", outside, 42) == "OK"
    (_, tv), (_, tm), (_, to) = c("BR.MGETV", key, marker, outside)
    assert c("BR.PROTECTION", key) == [20, tv]
    assert c("BR.PROTECTION", outside) == [0, to]
    assert c("COMMAND", "GETKEYS", "BR.PROTECTION", key) == [key]
    assert c("BR.PROTECTION", key, 0).startswith("-ERR")
    stamp = Stamp.fresh()
    init = (marker, tm, "SET", stamp.encode())
    put = (key, tv, "SET", 10)
    for cmd in [apply(put, init), apply((marker, tm, "SET", stamp.advance().encode())),
                apply(init)[:-2], apply((marker, tm, "KEEP", stamp.encode()))]:
        reject(c, cmd)
    assert c("BR.MGETV", key, marker) == [[None, tv], [None, tm]]
    initial = apply(init)
    applied, (tm,) = c(*initial)
    assert applied == 1
    update = stamp.advance()
    next_mark = (marker, tm, "SET", update.encode())
    credit = apply(put, next_mark)
    assert c("COMMAND", "GETKEYS", *credit) == [key, marker]
    assert c("BR.GET", key) is None and c("BR.GET", marker) == stamp.encode()
    for cmd in [
        apply(next_mark), apply(next_mark, put),
        apply(put), apply(put, next_mark)[:-2],
        apply(put, (marker, tm, "DEL")), apply(put, (marker, tm, "CHECK")),
        apply(put, (marker, tm, "PX", 1000, update.encode())),
        apply(put, (marker, tm, "KEEP", update.encode())),
        apply(put, (marker, tm, "PEXPIRE", 1000)),
        apply(put, (marker, tm, "PERSIST")),
        apply(put, (outside, to, "CHECK"), next_mark),
        apply((outside, to, "SET", 77), next_mark),
        ("BR.APPLY", *credit[1:]),
    ]:
        reject(c, cmd)
    for invalid in [stamp.encode(), replace(update, nonce=stamp.nonce).encode(),
                    stamp.advance(rotate=True).encode(), update.advance().encode(),
                    replace(update, dataset=b"\0"*16).encode(), b"DS18", update.encode()[:-1]]:
        reject(c, apply(put, (marker, tm, "SET", invalid)))
    valid = update.encode()
    for i, b in enumerate(valid):
        reject(c, apply(put, (marker, tm, "SET", valid[:i]+bytes([b^1])+valid[i+1:])))
    assert c("BR.MGETV", key, marker) == [[None, tv], [stamp.encode(), tm]]
    applied, (tv, tm) = saved = c(*credit)
    assert applied == 1
    assert c(*initial)[0] == 1
    assert other("BR.RESULT", key, credit[-1]) == saved
    before = [[b"10", tv], [update.encode(), tm], [b"42", to]]
    assert other("BR.MGETV", key, marker, outside) == before
    assert c("BR.GET", key) == c("BR.GET", key) == b"10"
    single = [
        ("SET", "oops"), ("GETDEL",), ("GETEX", "PX", 1), ("DEL",), ("PERSIST",),
        ("PEXPIRE", 9), ("EXPIRE", 0), ("INCR",), ("DECR",), ("INCRBY", 4, "ID", rid()),
        ("HSET", b"f", 1), ("HDEL", b"f"), ("HINCRBY", b"f", 1),
        ("LPUSH", b"a"), ("LPOP",), ("LINSERT", "AFTER", "b", "c"),
        ("SADD", "b"), ("SREM", "b"), ("ZADD", 3, "x"), ("ZINCRBY", 1, "x"),
    ]
    for k, v in [(key, tv), (marker, tm)]:
        for op, *args in single:
            reject(c, ("BR."+op, k, *args))
        for op, *args in [("CAS", "x"), ("CASDEL",), ("CASTTL", "PX", 10000), ("HCAS", "f", "x")]:
            reject(c, ("BR."+op, k, v, *args))
        for a, b in [(k, outside), (outside, k)]:
            for cmd in [
                ("BR.MSET", a, "abc", b, "abc"), ("BR.MSETNX", a, "a", b, "b"),
                ("BR.MSETNXID", rid(), a, 1, b, 2), ("BR.DEL", a, b), ("BR.DELID", rid(), a, b),
                ("BR.COPY", a, b, "REPLACE"), ("BR.RENAME", a, b), ("BR.RENAMENX", a, b),
                ("BR.SMOVE", a, b, "v"), ("BR.LMOVE", a, b, "LEFT", "RIGHT"), ("BR.RPOPLPUSH", a, b),
                ("BR.SINTERSTORE", a, b), ("BR.SUNIONSTORE", a, b), ("BR.SDIFFSTORE", a, b),
                ("BR.ZINTERSTORE", a, 1, b), ("BR.ZUNIONSTORE", a, 1, b), ("BR.ZDIFFSTORE", a, 1, b),
            ]:
                reject(c, cmd)
    reject(c, ("BR.MCAS", 1, outside, to, "x", "CHECK", 1, key, tv))
    assert other("BR.MGETV", key, marker, outside) == before
    assert other("BR.GET", key) == b"10" and c("BR.PTTL", marker) == -1
    # A current marker and stale business version must not advance the stamp.
    conflict = apply(put, (marker, tm, "SET", update.advance().encode()))
    assert other(*conflict) == [0, []]
    assert c("BR.MGETV", key, marker, outside) == before
    late = apply((key, tv, "SET", "never"), (marker, tm, "SET", update.advance().encode()))
    fence = update.advance(rotate=True)
    assert other(*apply((marker, tm, "SET", fence.encode())))[0] == 1
    assert c(*late) == [0, []] and c(*credit) == saved
    assert c("BR.MGET", key, marker, outside) == [b"10", fence.encode(), b"42"]
    print("Raw write isolation, full key discovery, marker rules, conflicts and old frames passed")


if __name__ == "__main__":
    with valkey("backend=memory") as port, Client(port) as c, Client(port) as other:
        exercise(c, other)
    with tikv() as pd:
        boundary = split(pd)
        with (valkey(f"pd_endpoints={pd}") as first,
              valkey(f"pd_endpoints={pd}", "cache_entries=64") as second,
              Client(first) as c, Client(second) as other):
            exercise(c, other)
        assert boundary()
