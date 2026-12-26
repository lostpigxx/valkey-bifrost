"""Seeded mixed-type commands against a colocated native Valkey namespace."""
import random

from module import Client, valkey
from p9_keys import A, B, F, read, SEED
from regions import assert_boundary, split
from stack import tikv

KEYS = [A, B, b"{demo}\x00\xff"]
VALUES = [b"", F, b"-1", b"ID", b"REPLACE", b"x", b"\xff"]
OPS = ("SET HSET SADD ZADD RPUSH MSETNX MGET MSET EXISTS DEL RENAME RENAMENX COPY "
       "COPY RENAME COPY DEL PERSIST PEXPIRE").split()


def operation(rng):
    pick = rng.choice
    cmd = pick(OPS)
    a, b, d = rng.choices(KEYS, k=3)
    x, y = rng.choices(VALUES, k=2)
    if cmd in ("RENAME", "RENAMENX", "COPY"):
        return (cmd, a, b, *(["REPLACE"] if cmd == "COPY" and rng.getrandbits(1) else []))
    if cmd in ("EXISTS", "DEL", "MGET"):
        return (cmd, *[a, b, d, a][:rng.randint(2, 4)])
    if cmd in ("MSETNX", "MSET"):
        return cmd, a, x, b, y, d, F
    return (cmd, a, *{"SET": (x,), "HSET": (x, y), "SADD": (x, y),
                      "ZADD": (rng.randint(-5, 5), x), "RPUSH": (x, y, x),
                      "PERSIST": (), "PEXPIRE": (pick([0, 600000]),)}[cmd])


def check(backend, version, steps=2500):
    seed = 9900+version
    rng = random.Random(seed)
    commands, types = set(), set()
    with valkey(backend, "cache_entries=64") as port, Client(port) as c:
        assert c("HELLO", version)
        assert c("BR.DEL", *KEYS) in range(4)
        for i in range(steps):
            args = operation(rng)
            commands.add(args[0])
            expected = c(*args)
            actual = c("BR."+args[0], *args[1:])
            if str(expected).startswith("-WRONGTYPE"):
                assert str(actual).startswith("-WRONGTYPE"), (seed, i, args, actual)
            else:
                assert expected == actual, (seed, i, args, expected, actual)
            for name in KEYS:
                a, b = read(c, name), read(c, name, "")
                types.add(a[0])
                assert a == b, (seed, i, args, name, a, b)
                x, y = c("BR.PTTL", name), c("PTTL", name)
                assert x == y or (0 < x <= 600000 and 0 < y <= 600000), (seed, i, name, x, y)
        assert set(OPS) == commands and types == set(SEED) | {"none"}
        print("Keyspace differential", backend, "RESP", version, "seed", seed, "steps", steps, "passed")


if __name__ == "__main__":
    for version in (2, 3):
        check("backend=memory", version)
    with tikv() as pd:
        split(pd)
        for version in (2, 3):
            check(f"pd_endpoints={pd}", version)
        assert_boundary(pd)
