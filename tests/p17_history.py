"""Check actual target transactions for linearizability and source confirmation separately."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p4_history import Event as Call, legal, exercise
from p10_model import assert_boundary
from p16_history import Session, Capture, capture
from p17_relay import Queue, make, publish, OPTIONS, Adjust, Inbox, fails, Pending
from regions import split
from stack import tikv


def transition(state, op):
    x, y, retired, receipt = state
    if op in ("a", "duplicate"):
        if op == "a" and receipt is not None:
            return state, receipt
        ok = int(not (x or y or retired))
        return (x or ok, y, retired, ok if op == "a" else receipt), ok
    if op == "b":
        ok = int(not (x or y))
        return (x, y or ok, retired, receipt), ok
    if op == "retire":
        ok = int(not (x or retired))
        return (x, y, retired or ok, receipt), ok
    if op == "query":
        return state, receipt
    score = 10*x+7*y
    if op == "score":
        return state, score
    assert op == "observe"
    return state, (x, y, retired, score)


def histories(root, peers, seed=1771, rounds=2048):
    initial = (0, 0, 0, None)
    for one, two in [("a", "duplicate"), ("a", "b"), ("retire", "a"), ("a", "retire")]:
        assert not legal(initial, [Call(0, 1, one, 1), Call(2, 3, two, 1)], transition)
    assert not legal(initial, [Call(0, 1, "a", 1), Call(2, 3, "observe", (1, 0, 0, 0))], transition)
    rng = Random(seed)
    raw = peers[0]
    src = Queue(Session(root/"source", raw), b"orders")
    target = Queue(Session(root/"target", raw), b"points")
    w = make(src, target)
    planner = make(src, Queue(Capture(root/"target", raw), target.name))
    box = planner.inbox
    score = target.business_key(b"score")
    totals = dict(confirmed=0, retired=0)
    with ThreadPoolExecutor(4) as pool:
        for i in range(rounds):
            assert raw("BR.SET", score, 0) == "OK"
            eid = publish(src, i.to_bytes(4, "big"))
            h = src.outbox.claim(eid, 300000)
            a = capture(lambda: planner.process(h, **OPTIONS))
            attempt = w.attempt(eid)
            intent, nonce = attempt.intent, attempt.nonce
            other = replace(intent, key=replace(intent.key, consumer=b"other"), changes=[Adjust(b"score", 7)])
            names = [box.marker(intent.key), box.marker(other.key), box.fence(intent.key, nonce)]
            commands = dict(a=a, duplicate=capture(lambda: box.consume(intent, nonce)),
                            b=capture(lambda: box.consume(other, nonce)),
                            retire=capture(lambda: box.retire(intent, nonce)),
                            query=("BR.RESULT", names[0], a[-1]), score=("BR.GET", score),
                            observe=("BR.MGET", *names, score))
            schedule = ["a", "a", "duplicate", "retire", "b", "observe", "observe", "query"]
            rng.shuffle(schedule)
            events = exercise(peers, pool, commands, schedule, ("observe", "query", "score", "observe"))
            assert len(events) == 16
            saved = {}
            normalized = []
            for call in events:
                v, op = call.reply, call.op
                if op == "observe":
                    assert len(v) == 4
                    for field, record in zip(v[:3], [intent, other, intent]):
                        assert field is None or field == record.encode()
                    v = (*(int(x is not None) for x in v[:3]), int(v[3]))
                elif op == "score":
                    v = int(v)
                elif v is not None:
                    key = "a" if op == "query" else op
                    assert isinstance(v, list) and len(v) == 2 and len(v[1]) == v[0]*int(commands[key][1])
                    assert saved.setdefault(key, v) == v
                    v = v[0]
                normalized.append(call._replace(reply=v))
            assert legal(initial, normalized, transition), (seed, i, sorted(normalized))
            for key in ("a", "duplicate", "b", "retire"):
                result = target.client.resolve(commands[key][-1])
                assert [int(result.applied), list(result.versions)] == saved[key]
            if saved["a"][0] or saved["duplicate"][0]:
                assert w.resume(h) == intent and w.audit(eid) == "delivered"
                totals["confirmed"] += 1
            else:
                assert saved["retire"][0] == 1
                fails(Pending, lambda: w.resume(h))
                assert not src.outbox.state(eid).delivered
                totals["retired"] += 1
    assert not target.client.pending() and all(totals.values())
    print("Relay seed", seed, "histories", rounds, "events", rounds*16, "linearizable", totals)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p17-history-") as tmp, tikv() as pd, ExitStack() as stack:
        split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32")) for _ in range(2)]
        peers = [stack.enter_context(Raw(ports[i % 2])) for i in range(4)]
        histories(Path(tmp), peers)
        assert_boundary(pd)
