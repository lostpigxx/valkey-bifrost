"""Independent state machine for four clients on two Valkey processes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random

from module import Client, valkey
from p4_history import Event, exercise, legal
from p8_history import split_rows
from p9_keys import A, B, F, SEED, put
from receipts import token
from regions import split
from restore import ctl
from stack import tikv


def step(state, op):
    x, y, result = state
    if op == "once":
        if result is not None:
            return state, result
        return (x, x or y, int(bool(x))), int(bool(x))
    if op in ("rename", "nx"):
        if not y:
            return state, "-ERR no such key"
        if op == "nx" and x:
            return state, 0
        return (y, None, result), "OK" if op == "rename" else 1
    if op == "set":
        return ("string", y, result), "OK"
    if op == "conditional":
        if x or y:
            return state, 0
        return ("string", "string", result), 1
    if op == "del":
        return (None, None, result), int(bool(x))+int(bool(y))
    if op == "pair":
        return state, [F if k == "string" else None for k in (x, y)]
    if op == "scan":
        return state, [b"0", [k for k, v in [(A, x), (B, y)] if v]]
    if op == "count":
        return state, 2*int(bool(x))+int(bool(y))
    if op == "status":
        return state, [b"MISSING" if result is None else b"COMMITTED", result]
    assert op in ("x", "y")
    return state, (x if op == "x" else y) or "none"


def check(pd, seed=990, rounds=256):
    rng = random.Random(seed)
    separated = split(pd)
    rows = split_rows(pd)
    kinds = list(SEED)
    initial = ("set", "list", None)
    assert not legal(initial, [Event(0, 1, "once", 1), Event(2, 3, "y", "list")], step)
    assert not legal(initial, [Event(0, 1, "del", 2), Event(2, 3, "count", 1)], step)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        for i in range(rounds):
            rid = token(600000)+str(i).encode()
            ops = {"once": ("BR.COPY", A, B, "REPLACE", "ID", rid),
                   "rename": ("BR.RENAME", B, A), "nx": ("BR.RENAMENX", B, A),
                   "del": ("BR.DEL", A, B, A), "conditional": ("BR.MSETNX", B, F, A, F),
                   "set": ("BR.SET", A, F), "count": ("BR.EXISTS", A, B, A),
                   "pair": ("BR.MGET", A, B), "x": ("BR.TYPE", A), "y": ("BR.TYPE", B),
                   "scan": ("BR.SLOTSCAN", A, 0), "status": ("BR.RESULT", A, rid, "WITHSTATUS")}
            init = (kinds[i % 5], kinds[(i//5) % 5], None)
            for k, kind in zip([A, B], init[:2]):
                put(clients[0], k, kind)
            schedule = ["once", "once", rng.choice(["nx", "rename"]), "del", "conditional"]
            schedule += rng.choices(list(ops), k=3)
            rng.shuffle(schedule)
            events = exercise(clients, pool, ops, schedule, ("x", "y", "pair", "status"))
            assert legal(init, events, step), (seed, i, init, sorted(events))
        assert "checked records=" in ctl(pd, 903, "check", 1, 1)
        assert separated() and rows()
        print("Keyspace seed", seed, "histories", rounds, "events", rounds*16, "linearizable")


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
