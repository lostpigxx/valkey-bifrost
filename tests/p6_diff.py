"""Seeded state-by-state comparisons against native Valkey in RESP2 and RESP3."""
import random

from module import Client, valkey
from p6_set import K, A, B, F
from regions import split
from stack import tikv

NAMES = (K, A, B, b"{demo}\xff")
MEMBERS = (b"", F, b"1", b"-1", b"01", b"{tag}", b"x\0", b"ID", b"*")
OPS = ("SADD SADD SADD SREM SISMEMBER SMISMEMBER SMEMBERS SSCAN SCARD SMOVE "
       "SUNION SINTER SDIFF SINTERCARD SUNIONSTORE SINTERSTORE SDIFFSTORE "
       "DEL EXPIRE PERSIST HSET SET MSET MGET").split()


def call(c, prefix, op, args):
    if op == "SSCAN":
        offset, seen = b"0", set()
        for _ in range(32):
            result = c(prefix+op, *args, offset, "COUNT", 2)
            if isinstance(result, str):
                assert result.startswith("-WRONGTYPE"), result
                return "-WRONGTYPE"
            offset, values = result
            seen.update(values)
            if offset == b"0":
                return seen
        raise AssertionError("nonterminating scan")
    value = c(prefix+op, *args)
    if isinstance(value, str) and value.startswith("-"):
        assert value.startswith("-WRONGTYPE"), (op, args, value)
        return "-WRONGTYPE"
    if op in ("SMEMBERS", "SUNION", "SINTER", "SDIFF"):
        assert len(value) == len(set(value))
        return set(value)
    if op == "HGETALL" and isinstance(value, list):
        return dict(zip(value[::2], value[1::2]))
    if op == "PTTL" and value > 0:
        assert value <= 3600000
        return "live"
    return value


def compare(c, seed, count=500):
    rng = random.Random(seed)
    seen = set()

    def match(op, *args):
        native = call(c, "", op, args)
        actual = call(c, "BR.", op, args)
        assert native == actual, (seed, i, op, args, native, actual)
        return native

    for i in range(count):
        op = rng.choice(OPS)
        seen.add(op)
        k, y, z = rng.choices(NAMES, k=3)
        m, n = rng.choices(MEMBERS, k=2)
        args = {
            "SADD": (k, m, n, m), "SREM": (k, m, m, n), "SISMEMBER": (k, m),
            "SMISMEMBER": (k, m, n, m), "SMOVE": (k, y, m),
            "SINTERCARD": (3, k, y, z, "LIMIT", rng.choice((0, 1, 2))),
            "EXPIRE": (k, rng.choice([0, 3600])), "HSET": (k, m, n),
            "SET": (k, m, rng.choice(("KEEPTTL", "XX", "NX"))),
            "MSET": (k, m, y, n), "MGET": (k, y, z),
        }.get(op, (k,))
        if op in ("SINTER", "SUNION", "SDIFF"):
            args = (k, y, z)
        elif op.endswith("STORE"):
            args = (k, y, z, rng.choice((k, y, z)))
        match(op, *args)
        for name in dict.fromkeys((k, y, z)):
            kind = match("TYPE", name)
            match("PTTL", name)
            if kind == "set":
                match("SMEMBERS", name)
                match("SCARD", name)
            elif kind == "hash":
                match("HGETALL", name)
            else:
                match("GET", name)
    assert seen == set(OPS)
    print(f"Set native differential seed={seed} commands={len(seen)} steps={count} passed", flush=True)


def check(backend):
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        for protocol in (2, 3):
            assert c("HELLO", protocol)
            compare(c, 680+protocol)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
