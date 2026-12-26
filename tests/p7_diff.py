"""Seeded reply and whole-state comparison with the native server."""
import random

from module import Client, valkey
from p6_set import A, B, F, K
from regions import split
from stack import tikv

KEYS = [A, B, K]
MEMBERS = [b"", F, b"a", b"01", b"1", b"x\0", b"\xff", b"ID"]
SCORES = ["-2", "0", "-0.5", "3.25", ".75", "1", "4e-1"]
OPS = ("ZADD ZADD ZADD ZADD ZREM ZINCRBY ZSCORE ZMSCORE ZRANK ZREVRANK ZCOUNT "
       "ZRANGE ZRANGE ZREMRANGEBYSCORE ZREMRANGEBYRANK ZUNION ZINTER ZDIFF ZINTERCARD "
       "ZUNIONSTORE ZINTERSTORE ZDIFFSTORE SADD SET DEL").split()


def operation(rng):
    pick = rng.choice
    op = pick(OPS)
    k, m, s = pick(KEYS), pick(MEMBERS), pick(SCORES)
    ranks = (rng.randint(-6, 2), rng.randint(-4, 5))
    bounds = (pick(["-inf", "(-1", "0"]), pick(["+inf", "(2", "3.25"]))
    show = pick([(), ("WITHSCORES",)])
    if op == "ZADD":
        flags = pick([(), ("NX",), ("XX",), ("GT",), ("LT", "XX")]) + pick([(), ("CH",)])
        pairs = pick([(s, m), (s, m, pick(SCORES), pick(MEMBERS)), ("INCR", s, m)])
        return (op, k, *flags, *pairs)
    if op in ("ZREM", "ZMSCORE"):
        return (op, k, m, pick(MEMBERS), m)
    if op in ("ZRANK", "ZREVRANK"):
        return (op, k, m, *pick([(), ("WITHSCORE",)]))
    if op == "ZRANGE":
        rev = pick([(), ("REV",)])
        window = pick([ranks, ((bounds[::-1] if rev else bounds) +
                              ("BYSCORE", "LIMIT", rng.randrange(3), pick([0, 3, -1])))])
        return (op, k, *window, *rev, *show)
    if op.startswith(("ZUNION", "ZINTER", "ZDIFF")):
        n = rng.randint(1, 3)
        args = (op,) + ((k,) if op.endswith("STORE") else ()) + (n, *rng.choices(KEYS, k=n))
        if op == "ZINTERCARD":
            return args + ("LIMIT", rng.randint(0, 2))
        if not op.startswith("ZDIFF"):
            args += ("WEIGHTS", *rng.choices([-2, 1, 3], k=n), "AGGREGATE", pick(["SUM", "MIN", "MAX"]))
        return args if op.endswith("STORE") else args+show
    return (op, k, *{"ZCOUNT": bounds, "ZREMRANGEBYSCORE": bounds, "ZREMRANGEBYRANK": ranks,
                     "SET": (m,), "SADD": (m,), "DEL": (), "ZINCRBY": (s, m), "ZSCORE": (m,)}[op])


def state(c, prefix, key):
    kind = c(prefix+"TYPE", key)
    if kind == "zset":
        return (kind, c(prefix+"ZRANGE", key, 0, -1, "WITHSCORES"),
                c(prefix+"ZMSCORE", key, *MEMBERS), c(prefix+"ZCARD", key))
    if kind == "set":
        return kind, set(c(prefix+"SMEMBERS", key))
    if kind == "string":
        return kind, c(prefix+"GET", key)
    assert kind == "none", kind
    return kind


def check(backend, version, steps=320):
    seed = 7900 + version
    rng = random.Random(seed)
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        c("HELLO", version)
        for k in KEYS:
            c("BR.DEL", k)
        for i in range(steps):
            args = operation(rng)
            expected = c(*args)
            actual = c("BR."+args[0], *args[1:])
            if isinstance(expected, str) and expected.startswith("-WRONGTYPE"):
                assert str(actual).startswith("-WRONGTYPE"), (seed, i, args, actual)
            else:
                assert actual == expected, (seed, i, args, actual, expected)
            for key in KEYS:
                a, b = state(c, "BR.", key), state(c, "", key)
                assert a == b, (seed, i, args, key, a, b)
        print("ZSet differential", backend, "RESP", version, "seed", seed, "steps", steps, "passed", flush=True)


if __name__ == "__main__":
    for version in (2, 3):
        check("backend=memory", version)
    with tikv() as pd:
        separated = split(pd)
        for version in (2, 3):
            check(f"pd_endpoints={pd}", version)
        assert separated()
