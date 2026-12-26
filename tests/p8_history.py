"""Bounded linearizability and duplicate-aware conservation on split Regions."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random
from threading import Barrier

from module import Client, valkey
from p4_history import Event, exercise, legal
from p8_list import A, B, F, contents
from receipts import token
from regions import local_api, split
from restore import ctl
from stack import tikv, wait


def split_rows(pd):
    # Split exactly between the two generation prefixes.
    assert len(A) == len(B) == 7 and A < B
    prefix = bytes([7]) + (903).to_bytes(2, "big") + len(B).to_bytes(2, "big") + B
    cut = (prefix[:8]+bytes([255])+prefix[8:]+bytes(4)+bytes([251])).hex().upper()
    api = local_api(pd)

    def separated():
        return any(r["start_key"].upper() == cut for r in api("regions")["regions"])

    api("regions/split", {"split_keys": [cut]})
    wait(separated)
    return separated


def step(state, op):
    x, y, committed, result = state
    if op == "once" and committed:
        return state, result
    if op in ("once", "move"):
        v = x[0] if x else None
        y = y+x[:1]
        return (x[1:], y, True, v) if op == "once" else (x[1:], y, committed, result), v
    if op == "back":
        return (y[-1:]+x, y[:-1], committed, result), y[-1] if y else None
    if op == "pop":
        return (x[2:], y, committed, result), list(x[:2]) if x else None
    if op == "push":
        return (x+(F,), y, committed, result), len(x)+1
    if op == "rotate":
        return (x[1:]+x[:1], y, committed, result), x[0] if x else None
    if op == "trim":
        return (x[-2:], y, committed, result), "OK"
    return state, {"x": list(x), "y": list(y), "head": x[0] if x else None,
                   "status": [b"COMMITTED" if committed else b"MISSING", result]}[op]


def histories(clients, pool, seed=880, rounds=128):
    rng = random.Random(seed)
    initial = ((F, b"", F), (b"stay",), False, None)
    assert not legal(initial, [Event(0, 1, "once", F), Event(2, 3, "once", b"")], step)
    assert not legal(initial, [Event(0, 1, "once", F), Event(2, 3, "y", [b"stay"])], step)
    for i in range(rounds):
        rid = token(600000)+str(i).encode()
        commands = {
            "once": ("BR.LMOVE", A, B, "LEFT", "RIGHT", "ID", rid),
            "move": ("BR.LMOVE", A, B, "LEFT", "RIGHT"),
            "back": ("BR.RPOPLPUSH", B, A), "push": ("BR.RPUSH", A, F),
            "pop": ("BR.LPOP", A, 2), "rotate": ("BR.LMOVE", A, A, "LEFT", "RIGHT"),
            "trim": ("BR.LTRIM", A, -2, -1), "head": ("BR.LINDEX", A, 0),
            "x": ("BR.LRANGE", A, 0, -1), "y": ("BR.LRANGE", B, 0, -1),
            "status": ("BR.RESULT", A, rid, "WITHSTATUS"),
        }
        for name, items in zip((A, B), initial[:2]):
            assert clients[0]("BR.DEL", name) in (0, 1)
            assert clients[0]("BR.RPUSH", name, *items) == len(items)
        assert all(c("BR.LINDEX", A, 0) == F for c in clients)
        schedule = ["once", "once", "back", "pop", "push"] + rng.choices(list(commands), k=3)
        rng.shuffle(schedule)
        history = exercise(clients, pool, commands, schedule, ("x", "y", "head", "status"))
        assert legal(initial, history, step), (seed, i, schedule, sorted(history))
    print(f"List seed={seed} histories={rounds} events={rounds*16} linearizable", flush=True)


def conserve(clients, pool):
    # An entry is either still pending, claimed by exactly one worker,
    # or consumed. Duplicate values must keep their full multiplicity.
    c = clients[0]
    for k in (A, B):
        assert c("BR.DEL", k) in (0, 1)
    original = [F, F, b"", b"same"] * 16
    for offset in range(0, len(original), 16):
        assert c("BR.RPUSH", A, *original[offset:offset+16]) == offset+16
    supplied = [str(i).encode() if i % 3 else F for i in range(40)]
    start = Barrier(4, timeout=15)

    def worker(i):
        peer = clients[i]
        start.wait()
        if i == 0:
            for m in supplied:
                assert isinstance(peer("BR.RPUSH", A, m), int)
            return []
        if i == 1:
            return [peer("BR.LPOP", A) for _ in range(16)]
        return [peer("BR.LMOVE", A, B, "LEFT", "RIGHT") for _ in range(24)]

    _, consumed, first, second = pool.map(worker, range(4))
    pending, claimed = contents(c, A), contents(c, B)
    assert Counter(first + second) == Counter(claimed)
    assert Counter(pending + consumed + claimed) == Counter(original + supplied)
    assert len(pending) == 40 and len(consumed) == 16 and len(claimed) == 48
    print("List concurrent produce, consume and claim conserved 104 entries", flush=True)


def check(pd):
    separated = split(pd)
    rows = split_rows(pd)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        histories(clients, pool)
        conserve(clients, pool)
        assert "checked records=" in ctl(pd, 903, "check", 1, 1)
        assert separated() and rows()


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
