"""Bounded linearizability of completed histories, including cached observations."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import lru_cache
from itertools import count
import random
from threading import Barrier, Lock
from typing import NamedTuple

from module import Client, valkey
from receipts import token
from regions import split
from stack import tikv

X, Y = b"{history}x", b"{history}y"


class Event(NamedTuple):
    start: int
    end: int
    op: str
    reply: object


def step(state, op):
    x, y, result = state
    if op == "read":
        return state, [x, y]
    if op == "get":
        return state, x
    if op == "other":
        return state, y
    if op == "result":
        return state, result
    if op == "exists":
        return state, int(x is not None)
    if op == "pair":
        return (b"7", b"8", result), "OK"
    if op in ("nx", "xx"):
        if (x is None) != (op == "nx"):
            return state, None
        return (b"3", y, result), "OK"
    if op == "take":
        return (None, y, result), x
    if op == "delete":
        return (None, y, result), int(x is not None)
    if op == "once" and result is not None:
        return state, result
    assert op in ("once", "inc")
    n = int(x or b"0") + (2 if op == "once" else 1)
    return (str(n).encode(), y, n if op == "once" else result), n


def legal(initial, history, transition=step):
    # Only overlapping intervals can be reordered. Memoize by remaining
    # operations AND model state, since several orderings may yield one state.
    predecessors = [sum(1 << j for j, e in enumerate(history) if e.end < cur.start)
                    for cur in history]

    @lru_cache(None)
    def visit(state, todo):
        if not todo:
            return True
        for i, e in enumerate(history):
            if todo & (1 << i) and not todo & predecessors[i]:
                after, reply = transition(state, e.op)
                if reply == e.reply and visit(after, todo ^ (1 << i)):
                    return True
        return False

    return visit(initial, (1 << len(history)) - 1)


def fixtures():
    initial = (b"0", b"0", None)
    assert legal(initial, [Event(0, 3, "inc", 2), Event(1, 2, "inc", 1)])
    assert not legal(initial, [Event(0, 1, "inc", 2), Event(2, 3, "inc", 1)])
    assert not legal(initial, [Event(0, 2, "pair", "OK"), Event(1, 3, "read", [b"7", b"0"])])
    assert not legal(initial, [Event(0, 1, "once", 2), Event(2, 3, "once", 4)])
    assert not legal(initial, [Event(0, 1, "inc", 1), Event(2, 3, "get", b"0")])


def commands_for(rid):
    return {
        "read": ("BR.MGET", X, Y), "get": ("BR.GET", X), "other": ("BR.GET", Y),
        "exists": ("BR.EXISTS", X), "pair": ("BR.MSET", X, 7, Y, 8),
        "take": ("BR.GETDEL", X), "delete": ("BR.DEL", X),
        "inc": ("BR.INCR", X), "once": ("BR.INCRBY", X, 2, "ID", rid),
        "result": ("BR.RESULT", X, rid),
        "nx": ("BR.SET", X, 3, "NX"), "xx": ("BR.SET", X, 3, "XX"),
    }


def exercise(clients, pool, commands, schedule, reads):
    ticks, mutex = count(), Lock()
    barrier = Barrier(4, timeout=15)

    def call(client, op):
        with mutex:
            start = next(ticks)
        reply = client(*commands[op])
        with mutex:
            return Event(start, next(ticks), op, reply)

    def worker(i):
        barrier.wait()
        return [call(clients[i], op) for op in schedule[i::4]]

    events = [event for batch in pool.map(worker, range(4)) for event in batch]
    events += [call(c, op) for c in clients[:2] for op in reads]
    return events


def run(clients, seed=410, rounds=48):
    rng = random.Random(seed)
    initial = (b"0", b"0", None)
    with ThreadPoolExecutor(4) as pool:
        for index in range(rounds):
            rid = token(300000) + str(index).encode()
            commands = commands_for(rid)
            assert clients[0]("BR.MSET", X, 0, Y, 0) == "OK"
            assert all(c("BR.GET", X) == b"0" for c in clients)
            schedule = ["read", "pair", "once", "once"] + rng.choices(list(commands), k=4)
            rng.shuffle(schedule)
            events = exercise(clients, pool, commands, schedule, ("get", "other", "read", "result"))
            assert legal(initial, events), (seed, index, schedule, sorted(events))
    print(f"seed={seed} histories={rounds} events={16*rounds} linearizable", flush=True)


def check(pd):
    separated = split(pd)
    with ExitStack() as stack:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        run([stack.enter_context(Client(ports[i % 2])) for i in range(4)])
        assert separated()


if __name__ == "__main__":
    fixtures()
    with tikv() as endpoint:
        check(endpoint)
