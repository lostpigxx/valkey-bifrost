"""Check concurrent Set histories against a small, independent state machine."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random

from module import Client, valkey
from p4_history import Event, exercise, legal
from p6_set import A, B, F
from receipts import token
from regions import local_api, split
from stack import tikv, wait


def step(state, op):
    x, y, receipt = state
    if op == "once":
        if receipt is not None:
            return state, receipt
        moved = int(F in x)
        return (x-{F}, y | ({F} if moved else set()), moved), moved
    if op == "back":
        return (x | ({F} if F in y else set()), y-{F}, receipt), int(F in y)
    if op == "add":
        return (x | {F}, y, receipt), int(F not in x)
    if op == "remove":
        return (x, y-{F}, receipt), int(F in y)
    if op == "merge":
        return (x | y, y, receipt), len(x | y)
    if op == "subtract":
        return (x, y-x, receipt), len(y-x)
    return state, {"x": sorted(x), "y": sorted(y), "receipt": receipt,
                   "member": int(F in x), "union": sorted(x | y),
                   "intersection": len(x & y)}[op]


def split_members(pd):
    # In addition to the 02 metadata boundary, split at the 05 prefix
    # of B. A and B have equal lengths and all generations of A precede B.
    assert len(A) == len(B) == 7 and A < B
    prefix = b"\x05" + (903).to_bytes(2, "big") + len(B).to_bytes(2, "big") + B
    # PD expects groups of eight bytes followed by FF minus padding.
    cut = (prefix[:8]+b"\xff"+prefix[8:]+bytes(4)+b"\xfb").hex().upper()
    api = local_api(pd)

    def separated():
        return any(r["start_key"].upper() == cut for r in api("regions")["regions"])

    api("regions/split", {"split_keys": [cut]})
    wait(separated)
    return separated


def check(pd, seed=688, rounds=64):
    separated = split(pd)
    separate_members = split_members(pd)
    rng = random.Random(seed)
    initial = (frozenset((F, b"x")), frozenset((b"y",)), None)
    for op, invalid in [("union", [b"x", b"y"]), ("intersection", 1)]:
        assert not legal(initial, [Event(0, 3, "once", 1), Event(1, 2, op, invalid)], step)
    assert not legal(initial, [Event(0, 1, "once", 1), Event(2, 3, "once", 0)], step)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        for i in range(rounds):
            rid = token(300000)+str(i).encode()
            commands = {
                "once": ("BR.SMOVE", A, B, F, "ID", rid), "back": ("BR.SMOVE", B, A, F),
                "add": ("BR.SADD", A, F), "remove": ("BR.SREM", B, F),
                "merge": ("BR.SUNIONSTORE", A, A, B), "subtract": ("BR.SDIFFSTORE", B, B, A),
                "member": ("BR.SISMEMBER", A, F), "receipt": ("BR.RESULT", A, rid),
                "x": ("BR.SMEMBERS", A), "y": ("BR.SMEMBERS", B),
                "union": ("BR.SUNION", A, B), "intersection": ("BR.SINTERCARD", 2, A, B),
            }
            for name, items in zip((A, B), initial[:2]):
                assert clients[0]("BR.DEL", name) in (0, 1)
                assert clients[0]("BR.SADD", name, *sorted(items)) == len(items)
            assert all(c("BR.SISMEMBER", A, F) == 1 for c in clients)
            schedule = ["once", "once", "back", "merge", "subtract"] + rng.choices(list(commands), k=3)
            rng.shuffle(schedule)
            history = exercise(clients, pool, commands, schedule, ("x", "y", "member", "receipt"))
            assert legal(initial, history, step), (seed, i, schedule, sorted(history))
        print(f"Set seed={seed} histories={rounds} events={rounds*16} linearizable", flush=True)
        assert separated() and separate_members()


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
