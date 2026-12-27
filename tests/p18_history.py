"""Real races between a delayed credit and the target-side generation fence."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p4_history import legal, exercise, Event
from p16_model import Session
from p17_relay import slot
from p18_control import Control, ROUTE, Queue
from p18_guard import Relay, intercept, publish, OPTIONS
from regions import split, assert_boundary
from stack import tikv


def step(state, op):
    winner, credit, fence = state
    if op == "observe":
        return state, (winner, int(winner == 1), 10*int(winner == 1))
    if op == "read-credit":
        return state, credit
    if op == "read-fence":
        return state, fence
    ok = int(winner == 0)
    if op == "credit":
        if credit is not None:
            return state, credit
        return (winner or 1, ok, fence), ok
    assert op == "fence"
    if fence is not None:
        return state, fence
    return (winner or 2, credit, ok), ok


def histories(root, peers, seed=1818, rounds=2048):
    initial = (0, None, None)
    for x, y in [("fence", 1), ("read-credit", 0), ("credit", 0),
                 ("observe", (1, 0, 10)), ("observe", (1, 1, 0)), ("observe", (2, 0, 0))]:
        assert not legal(initial, [Event(0, 1, "credit", 1), Event(2, 3, x, y)], step)
    rng = Random(seed)
    left, right = Session(root/"left", peers[0]), Session(root/"right", peers[1])
    totals = [0, 0]
    with ThreadPoolExecutor(4) as pool:
        for i in range(rounds):
            tag = str(i).encode()
            src, dst = Queue(left, b"orders"+tag), Queue(right, b"points"+tag)
            if slot(src) == slot(dst):
                dst = Queue(right, b"bonus"+tag)
            assert slot(src) != slot(dst)
            c = Control(root/str(i), src, dst, **ROUTE)
            c.provision()
            w = Relay(c)
            eid = publish(w.queue)
            delivery = w.box.claim(eid, 600000)
            site = c.sites[1]
            base = site.read().stamp.encode()
            credit = intercept(site, lambda: w.process(delivery, **OPTIONS))
            c.freeze()
            plan = c.preview()["plan"]
            fence = intercept(site, lambda: c.rotate(plan))
            assert credit[0] == fence[0] == b"BR.APPLYV"
            assert credit[-6] == fence[2] == site.key and credit[-5] == fence[3]
            branches = [base, credit[-3], fence[-3]]
            commands = {"credit": credit, "fence": fence,
                        "observe": ("BR.MGET", site.key, credit[2], dst.business_key(b"score")),
                        "read-credit": ("BR.RESULT", credit[2], credit[-1]),
                        "read-fence": ("BR.RESULT", fence[2], fence[-1])}
            schedule = ["credit", "fence", "observe", "read-credit", "read-fence", "observe", "credit", "fence"]
            rng.shuffle(schedule)
            calls = exercise(peers, pool, commands, schedule, ("observe", "read-credit", "read-fence", "observe"))
            assert len(calls) == 16
            replies, timeline = {}, []
            for call in calls:
                op, val = call.op, call.reply
                if op == "observe":
                    assert val[1] is None or val[1] == credit[5]
                    assert val[2] in (None, b"10")
                    val = (branches.index(val[0]), int(val[1] is not None), int(val[2] or b"0"))
                elif val is not None:
                    name = op.removeprefix("read-")
                    assert isinstance(val, list) and len(val) == 2
                    assert val[0] in (0, 1) and len(val[1]) == val[0]*int(commands[name][1])
                    assert replies.setdefault(name, val) == val
                    val = val[0]
                timeline.append(call._replace(reply=val))
            assert legal(initial, timeline, step), (seed, i, timeline)
            won = replies["credit"][0]
            assert won+replies["fence"][0] == 1
            assert c.resume(plan) == 2
            w = Relay(c)
            assert w.audit(eid) == ("confirmable" if won else "pending")
            assert not w.box.state(eid).delivered
            assert peers[0]("BR.GET", dst.business_key(b"score")) == (b"10" if won else None)
            totals[won] += 1
            if i % 256 == 255:
                print("Race histories", i+1, totals)
    assert all(totals)
    print("Recovery seed", seed, "histories", rounds, "events", rounds*16, "linearizable", totals)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p18-history-") as folder, tikv() as pd, ExitStack() as stack:
        split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32")) for _ in range(2)]
        peers = [stack.enter_context(Raw(ports[i % 2])) for i in range(4)]
        histories(Path(folder), peers)
        assert_boundary(pd)
