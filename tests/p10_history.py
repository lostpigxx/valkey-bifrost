"""Bounded linearizability and application invariants with conflicting writers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from random import Random

from module import Client, valkey
from p4_history import Event, exercise, legal
from p10_model import assert_boundary
from p9_keys import A, B, F
from receipts import token
from regions import local_api, split
from stack import wait
from restore import ctl
from stack import tikv


def step(state, op):
    x, y, a, b, result = state
    if op == "read":
        return state, [x, y]
    if op in ("x", "y"):
        return state, x if op == "x" else y
    if op == "status":
        return state, [b"MISSING" if result is None else b"COMMITTED", result]
    if op == "once":
        if result is not None:
            return state, result
        if not (a and b):
            return (x, y, a, b, 0), 0
        return (b"9", b"21", False, False, 1), 1
    if op == "guard":
        if a and b:
            return (F, y, False, b, result), 1
        return state, 0
    if op == "b":
        return (x, y, a, False, result), int(b)
    assert op in ("a", "del")
    if not a:
        return state, 0
    return (None if op == "del" else b"10", y, False, b, result), 1


def histories(clients, pool, seed=1010, rounds=512):
    rng = Random(seed)
    initial = (b"10", b"20", True, True, None)
    assert not legal(initial, [Event(0, 1, "a", 1), Event(2, 3, "del", 1)], step)
    assert not legal(initial, [Event(0, 2, "once", 1), Event(1, 3, "read", [b"9", b"20"])], step)
    for i in range(rounds):
        rid = token(600000)+str(i).encode()
        c = clients[0]
        assert c("BR.MSET", A, 10, B, 20) == "OK"
        (_, a), (_, b) = c("BR.MGETV", A, B)
        ops = {"once": ("BR.MCAS", 2, A, a, 9, B, b, 21, "ID", rid),
               "guard": ("BR.MCAS", 1, A, a, F, "CHECK", 1, B, b),
               "a": ("BR.CAS", A, a, 10), "b": ("BR.CAS", B, b, 20),
               "del": ("BR.CASDEL", A, a), "status": ("BR.RESULT", A, rid, "WITHSTATUS"),
               "x": ("BR.GET", A), "y": ("BR.GET", B), "read": ("BR.MGET", A, B)}
        schedule = ["once", "once", "guard", "read", "status", "del", "a", "b"]
        rng.shuffle(schedule)
        events = exercise(clients, pool, ops, schedule, ("x", "y", "read", "status"))
        assert legal(initial, events, step), (seed, i, sorted(events))
    print("Conditional seed", seed, "histories", rounds, "events", rounds*16, "linearizable")


def business(clients, pool):
    c = clients[0]
    assert c("BR.MSET", A, 100, B, 100) == "OK"

    def transfer(i):
        conn = clients[i]
        x, y = (A, B) if i % 2 else (B, A)
        for n in range(30):
            for attempt in range(200):
                (debit, a), (credit, b) = conn("BR.MGETV", x, y)
                assert int(debit)+int(credit) == 200 and min(int(debit), int(credit)) > 0
                rid = token(600000)+f"t{i}-{n}-{attempt}".encode()
                reply = conn("BR.MCAS", 2, x, a, int(debit)-1, y, b, int(credit)+1, "ID", rid)
                assert reply in (0, 1), reply
                if reply == 1:
                    break
            else:
                raise AssertionError("transfer did not finish")

    list(pool.map(transfer, range(4)))
    assert c("BR.MGET", A, B) == [b"100", b"100"]
    assert c("BR.SET", A, 60) == "OK"

    def reserve(conn):
        count = 0
        while True:
            stock, t = conn("BR.GETV", A)
            if stock == b"0":
                return count
            assert int(stock) > 0
            reply = conn("BR.CAS", A, t, int(stock)-1)
            assert reply in (0, 1)
            count += reply

    assert sum(pool.map(reserve, clients)) == 60 and c("BR.GET", A) == b"0"
    assert c("BR.DEL", A) == 1
    assert c("BR.HSET", A, F, "pending") == 1
    for old, new in [(b"pending", b"paid"), (b"paid", b"shipped")]:
        state, v = c("BR.HGETV", A, F)
        assert state == old
        def advance(conn):
            return conn("BR.HCAS", A, v, F, new)
        assert sorted(pool.map(advance, clients)) == [0, 0, 0, 1]
    assert c("BR.HGET", A, F) == b"shipped"
    print("120 transfers, 60 reservations and two exclusive transitions passed")


def check(pd):
    split(pd)
    api = local_api(pd)
    cut = "0800000000000000F8"
    api("regions/split", {"split_keys": [cut]})
    def rows():
        return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
    wait(rows)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        clients = [stack.enter_context(Client(ports[i % 2])) for i in range(4)]
        histories(clients, pool)
        business(clients, pool)
        assert "checked records=" in ctl(pd, 903, "check", 1, 1)
        assert_boundary(pd)
        assert rows()


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
