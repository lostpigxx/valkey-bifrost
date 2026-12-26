"""Race two real, fully prepared transactions against release and renewal."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p4_history import Event as Call, exercise, legal
from p10_model import assert_boundary
from p15_queue import Queue
from p16_model import Session
from bifrost_business import Adjust, Event
from regions import split
from stack import tikv


class Prepared(Exception):
    pass


class Capture(Session):
    """Stop after journaling, just before sending the actual protocol frame."""
    def _request(self, parts):
        if parts[0] in self._writes:
            raise Prepared(parts)
        return super()._request(parts)


def capture(action):
    try:
        action()
    except Prepared as exc:
        return exc.args[0]
    raise AssertionError("missing transaction")


def transition(state, op):
    x, y, receipt = state
    winner = "paid" in (x, y)
    if op == "a":
        if receipt is not None:
            return state, receipt
        ok = x == "live" and not winner
        return ("paid" if ok else x, y, int(ok)), int(ok)
    if op == "b":
        ok = y == "live" and not winner
        return (x, "paid" if ok else y, receipt), int(ok)
    if op == "release":
        return ("free" if x == "live" else x, y, receipt), int(x == "live")
    if op == "renew":
        return (x, "new" if y == "live" else y, receipt), int(y == "live")
    if op == "query":
        return state, receipt
    stock = b"0" if winner else b"1"
    points = b"5" if x == "paid" else b"7" if y == "paid" else b"0"
    if op in ("stock", "points"):
        return state, stock if op == "stock" else points
    assert op == "observe"
    values = [stock, points]
    for s in (x, y):
        values.extend([None, None, None, b"ok", b"pending"] if s == "paid" else
                      [b"job", None if s == "free" else s, b"1/3", None, None])
    return state, values


def histories(folder, clients, seed=1661, rounds=1024):
    rng = Random(seed)
    initial = ("live", "live", None)
    assert not legal(initial, [Call(0, 2, "a", 1), Call(1, 3, "b", 1)], transition)
    assert not legal(initial, [Call(0, 1, "release", 1), Call(2, 3, "a", 1)], transition)
    assert not legal(initial, [Call(0, 1, "a", 1), Call(2, 3, "points", b"0")], transition)
    raw = clients[0]
    queue = Queue(Session(folder/"journal", raw), b"history")
    planner = Queue(Capture(folder/"journal", raw), queue.name)
    stock, points = queue.business_key(b"stock"), queue.business_key(b"points")
    with ThreadPoolExecutor(4) as pool:
        for i in range(rounds):
            assert raw("BR.MSET", stock, 1, points, 0) == "OK"
            keys = [stock, points]
            owners = []
            commands = {"stock": ("BR.GET", stock), "points": ("BR.GET", points)}
            for label, reward in (("a", 5), ("b", 7)):
                job = f"{i}-{label}".encode()
                assert queue.enqueue(job, b"job")
                h = queue.claim(job, 900000)
                owners.append(h.owner)
                keys.extend(queue._keys(job)[:4])
                keys.append(queue.outbox.event_id(job, 0))
                commands[label] = capture(lambda: planner.complete(
                    h, operation_id=job, result=b"ok", events=[Event(b"paid", job)],
                    changes=[Adjust(b"stock", -1, minimum=0), Adjust(b"points", reward)]))
                if label == "a":
                    commands["release"] = ("BR.CASDEL", keys[3], h.version)
                    commands["query"] = ("BR.RESULT", keys[3], commands["a"][-1])
                else:
                    commands["renew"] = ("BR.CAS", keys[8], h.version, b"r"*16, "PX", 900000)
            commands["observe"] = ("BR.MGET", *keys)
            schedule = ["a", "a", "b", "release", "renew", "observe", "query", "observe"]
            rng.shuffle(schedule)
            events = exercise(clients, pool, commands, schedule, ("stock", "points", "query", "observe"))
            replies = {}
            normalized = []
            for e in events:
                reply = e.reply
                if e.op in ("a", "b", "query") and reply is not None:
                    assert isinstance(reply, list) and len(reply[1]) == 10*reply[0], e
                    who = "a" if e.op == "query" else e.op
                    assert replies.setdefault(who, reply) == reply
                    reply = reply[0]
                if e.op == "observe":
                    for j, owner in zip((3, 8), owners):
                        if reply[j] == owner:
                            reply[j] = "live"
                        elif reply[j] == b"r"*16:
                            reply[j] = "new"
                normalized.append(e._replace(reply=reply))
            assert legal(initial, normalized, transition), (seed, i, sorted(normalized))
            for who in ("a", "b"):
                result = queue.client.resolve(commands[who][-1])
                assert list(result.versions) == replies[who][1] and result.applied == bool(replies[who][0])
                audit = queue.audit(f"{i}-{who}".encode())
                assert (audit is not None) == result.applied
    assert not queue.client.pending()
    print("Business seed", seed, "histories", rounds, "events", 16*rounds, "linearizable")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p16-history-") as folder, tikv() as pd, ExitStack() as stack:
        split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=16")) for _ in range(2)]
        histories(Path(folder), [stack.enter_context(Raw(ports[i % 2])) for i in range(4)])
        assert_boundary(pd)
