"""Native Valkey oracle. Compare every result and all list contents in both protocols."""
import random

from module import Client, valkey
from p8_list import A, B, F, K
from regions import split
from stack import tikv

KEYS = [A, B, K]
VALUES = [b"", F, b"1", b"1", b"01", b"x\0", b"\xff", b"ID", b"LEFT"]
OPS = ("LPUSH RPUSH LPUSH RPUSH LPUSHX RPUSHX LPOP RPOP LLEN LRANGE LINDEX LSET "
       "LTRIM LREM LINSERT LPOS LMOVE LMOVE RPOPLPUSH DEL SET").split()


def operation(rng):
    pick = rng.choice
    op, k, value = pick(OPS), pick(KEYS), pick(VALUES)
    index = rng.randint(-6, 5)
    side = lambda: pick(("LEFT", "RIGHT"))
    if op.endswith(("PUSH", "PUSHX")) and op != "RPOPLPUSH":
        return (op, k, *rng.choices(VALUES, k=rng.randint(1, 4)))
    if op in ("LPOP", "RPOP"):
        return (op, k, *pick([(), (0,), (1,), (4,)]))
    if op == "LPOS":
        return (op, k, value, "RANK", pick([-3, -1, 1, 2]),
                *pick([(), ("COUNT", 0), ("COUNT", 2)]), "MAXLEN", pick([0, 3]))
    if op == "LINSERT":
        return (op, k, pick(["BEFORE", "AFTER"]), pick(VALUES), value)
    if op == "LMOVE":
        return (op, k, pick(KEYS), side(), side())
    if op == "RPOPLPUSH":
        return (op, k, pick(KEYS))
    if op in ("LRANGE", "LTRIM"):
        return (op, k, index, rng.randint(-4, 9))
    if op in ("LREM", "LSET"):
        return (op, k, index, value)
    return (op, k, *{"SET": (value,), "DEL": (), "LLEN": (), "LINDEX": (index,)}[op])


def state(c, prefix, k):
    kind = c(prefix+"TYPE", k)
    if kind == "string":
        return kind, c(prefix+"GET", k)
    if kind == "list":
        return kind, c(prefix+"LLEN", k), c(prefix+"LRANGE", k, 0, -1), c(prefix+"LINDEX", k, -1)
    assert kind == "none", kind
    return kind


def check(backend, version, steps=1000):
    seed = 8800 + version
    rng = random.Random(seed)
    seen = set()
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        c("HELLO", version)
        for k in KEYS:
            c("BR.DEL", k)
        for i in range(steps):
            args = operation(rng)
            seen.add(args[0])
            expected = c(*args)
            actual = c("BR."+args[0], *args[1:])
            if isinstance(expected, str) and expected.startswith("-WRONGTYPE"):
                assert str(actual).startswith("-WRONGTYPE"), (seed, i, args, actual)
            else:
                assert actual == expected, (seed, i, args, actual, expected)
            for k in KEYS:
                a, b = state(c, "BR.", k), state(c, "", k)
                assert a == b, (seed, i, args, k, a, b)
            # A native string is useful as a wrong-type operand for a few
            # operations. Periodically release it so list edits dominate.
            if i % 9 == 0:
                for k in KEYS:
                    if c("TYPE", k) == "string":
                        assert c("BR.DEL", k) == c("DEL", k) == 1
        assert seen == set(OPS)
        print("List native differential", backend, "RESP", version, "seed", seed, "steps", steps, "passed", flush=True)


if __name__ == "__main__":
    for version in (2, 3):
        check("backend=memory", version)
    with tikv() as pd:
        separated = split(pd)
        for version in (2, 3):
            check(f"pd_endpoints={pd}", version)
        assert separated()
