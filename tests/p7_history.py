"""Independent small-state checker for increments and overlapping STORE."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random

from module import Client, valkey
from p4_history import Event, exercise, legal
from p6_history import split_members
from p6_set import A, B, F
from p7_faults import split_indexes
from receipts import token
from regions import split
from restore import ctl
from stack import tikv


def score(n):
    return None if n is None else str(n).encode()


def step(state, op):
    x, y, receipt = state
    if op == "once" and receipt is not None:
        return state, score(receipt)
    if op in ("once", "inc"):
        n = (x or 0) + (2 if op == "once" else 1)
        return (n, y, n if op == "once" else receipt), score(n)
    if op == "copy":
        return (x, x, receipt), int(x is not None)
    if op == "union":
        n = None if x is None and y is None else (x or 0) + (y or 0)
        return (n, y, receipt), int(n is not None)
    if op == "del":
        return (None, y, receipt), int(x is not None)
    if op == "gt":
        return (max(x or 0, 4), y, receipt), int(x is None or x < 4)
    return state, {"x": score(x), "y": score(y), "result": score(receipt),
                   "range": [] if x is None else [F, score(x)],
                   "both": [] if x is None or y is None else [F, score(x+y)]}[op]


def check(pd, seed=790, rounds=64):
    separated, members, indexes = split(pd), split_members(pd), split_indexes(pd)
    rng = random.Random(seed)
    initial = (1, 3, None)
    assert not legal(initial, [Event(0, 1, "once", b"3"), Event(2, 3, "once", b"5")], step)
    assert not legal(initial, [Event(0, 3, "union", 1), Event(1, 2, "range", [F, b"3"])], step)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        for i in range(rounds):
            rid = token(300000)+str(i).encode()
            commands = {
                "once": ("BR.ZINCRBY", A, 2, F, "ID", rid), "inc": ("BR.ZINCRBY", A, 1, F),
                "del": ("BR.ZREMRANGEBYRANK", A, 0, -1), "gt": ("BR.ZADD", A, "GT", "CH", 4, F),
                "union": ("BR.ZUNIONSTORE", A, 2, A, B), "copy": ("BR.ZUNIONSTORE", B, 1, A),
                "x": ("BR.ZSCORE", A, F), "y": ("BR.ZSCORE", B, F),
                "result": ("BR.RESULT", A, rid), "range": ("BR.ZRANGE", A, 0, -1, "WITHSCORES"),
                "both": ("BR.ZINTER", 2, A, B, "WITHSCORES"),
            }
            for name, value in zip((A, B), initial[:2]):
                assert clients[0]("BR.ZADD", name, value, F) in (0, 1)
            assert all(c("BR.ZSCORE", A, F) == b"1" for c in clients)
            schedule = ["once", "once", "copy", "union", "both"] + rng.choices(list(commands), k=3)
            rng.shuffle(schedule)
            history = exercise(clients, pool, commands, schedule, ("x", "y", "range", "result"))
            assert legal(initial, history, step), (seed, i, schedule, sorted(history))
        assert separated() and members() and indexes()
        assert "checked records=" in ctl(pd, 903, "check", 1, 1)
        print(f"ZSet seed={seed} histories={rounds} events={rounds*16} linearizable", flush=True)


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
