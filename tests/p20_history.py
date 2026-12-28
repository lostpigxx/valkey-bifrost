"""Race a valid credit and cutover with unguarded attempts at the same keys."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from random import Random

from module import Client, valkey
from p4_history import legal, exercise, Event
from p18_history import step as recovery
from p20_commands import Stamp, apply
from regions import assert_boundary, split
from stack import tikv


def step(state, op):
    if op in ("erase", "legacy"):
        return state, "protected"
    return recovery(state, op)


def cases(peers, rounds=1024):
    rng = Random(2020)
    initial = (0, None, None)
    assert not legal(initial, [Event(0, 1, "erase", 1)], step)
    assert not legal(initial, [Event(0, 1, "legacy", "OK")], step)
    assert not legal(initial, [Event(0, 1, "credit", 1),
                              Event(2, 3, "observe", (1, 0, 0))], step)
    results = [0, 0]
    warm = peers[0]
    with ThreadPoolExecutor(4) as pool:
        for i in range(rounds):
            prefix = f"{{bfq20:{i:06x}}}:".encode()
            key, marker = prefix+b"score", prefix+b"dataset18"
            base = Stamp.fresh()
            (_, kt), (_, mt) = warm("BR.MGETV", key, marker)
            ok, (current,) = warm(*apply((marker, mt, "SET", base.encode())))
            assert ok == 1
            branches = [base.encode(), base.advance().encode(), base.advance(rotate=True).encode()]
            credit = apply((key, kt, "SET", 10), (marker, current, "SET", branches[1]))
            fence = apply((marker, current, "SET", branches[2]))
            commands = dict(credit=credit, fence=fence, erase=("BR.DEL", marker),
                            legacy=("BR.SET", key, 999), observe=("BR.MGET", marker, key))
            commands["read-credit"] = ("BR.RESULT", key, credit[-1])
            commands["read-fence"] = ("BR.RESULT", marker, fence[-1])
            schedule = ["credit", "fence", "erase", "legacy", "credit", "fence", "observe", "observe"]
            rng.shuffle(schedule)
            calls = exercise(peers, pool, commands, schedule, ("observe", "read-credit", "read-fence", "observe"))
            assert len(calls) == 16
            seen, events = {}, []
            for event in calls:
                op, reply = event.op, event.reply
                if op in ("erase", "legacy"):
                    assert reply.startswith("-PROTECTED ")
                    reply = "protected"
                elif op == "observe":
                    mark, value = reply
                    assert value in (None, b"10")
                    reply = (branches.index(mark), int(value is not None), int(value or b"0"))
                elif reply is not None:
                    name = op.removeprefix("read-")
                    assert isinstance(reply, list) and len(reply) == 2
                    assert reply[0] in (0, 1) and len(reply[1]) == reply[0]*commands[name][1]
                    assert seen.setdefault(name, reply) == reply
                    reply = reply[0]
                events.append(event._replace(reply=reply))
            assert legal(initial, events, step), (i, events)
            assert seen["credit"][0]+seen["fence"][0] == 1
            results[seen["credit"][0]] += 1
    assert all(results)
    print("P20 seed 2020 histories", rounds, "events", rounds*16, "linearizable", results)


if __name__ == "__main__":
    # This history requires the exact two-Region layout throughout the race.
    # Keep the explicit 02 split, suppressing load-driven splits of 04.
    with tikv(fixed_layout=True) as pd, ExitStack() as stack:
        ready = split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32")) for _ in range(2)]
        cases([stack.enter_context(Client(ports[i % 2])) for i in range(4)])
        assert_boundary(pd)
        assert ready()
