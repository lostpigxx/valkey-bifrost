"""Check a model of a two-field Hash, whole-key deletion and durable receipts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random

from module import Client, valkey
from p4_history import Event, exercise, legal
from p5_hash import K, F
from receipts import token
from regions import split
from stack import tikv


def step(state, op):
    x, y, receipt = state
    size = int(x is not None) + int(y is not None)
    if op == "read":
        return state, [x, y]
    if op == "get":
        return state, x
    if op == "size":
        return state, size
    if op == "result":
        return state, receipt
    if op == "set":
        return (b"7", b"9", receipt), 2-size
    if op == "remove":
        return (None, y, receipt), int(x is not None)
    if op == "delete":
        return (None, None, receipt), int(size > 0)
    if op == "nx":
        return (x, y if y is not None else b"3", receipt), int(y is None)
    if op == "once" and receipt is not None:
        return state, receipt
    assert op in ("once", "inc")
    n = int(x or b"0") + (2 if op == "once" else 1)
    return (str(n).encode(), y, n if op == "once" else receipt), n


def check(pd, seed=588, rounds=64):
    separated = split(pd)
    rng = random.Random(seed)
    initial = (b"0", b"0", None)
    assert not legal(initial, [Event(0, 2, "delete", 1), Event(3, 4, "size", 2)], step)
    assert not legal(initial, [Event(0, 3, "set", 0), Event(1, 2, "read", [b"7", b"0"])], step)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        for i in range(rounds):
            rid = token(300000)+str(i).encode()
            commands = {
                "set": ("BR.HSET", K, F, 7, "", 9), "delete": ("BR.DEL", K),
                "remove": ("BR.HDEL", K, F), "nx": ("BR.HSETNX", K, "", 3),
                "once": ("BR.HINCRBY", K, F, 2, "ID", rid), "result": ("BR.RESULT", K, rid),
                "get": ("BR.HGET", K, F), "read": ("BR.HMGET", K, F, ""),
                "inc": ("BR.HINCRBY", K, F, 1), "size": ("BR.HLEN", K),
            }
            assert clients[0]("BR.HSET", K, F, 0, "", 0) in (0, 1, 2)
            assert all(c("BR.HGET", K, F) == b"0" for c in clients)
            schedule = ["set", "once", "once", "read"] + rng.choices(list(commands), k=4)
            rng.shuffle(schedule)
            events = exercise(clients, pool, commands, schedule, ("get", "size", "read", "result"))
            assert legal(initial, events, step), (seed, i, schedule, sorted(events))
        print(f"Hash seed={seed} histories={rounds} events={16*rounds} linearizable")
        assert separated()


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
