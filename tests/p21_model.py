"""Seeded independent per-subscriber progress, active owner and score model."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import json
import sqlite3
import sys
import zlib

from p21_stream import routes, Stream, Raw, valkey, tikv, fails
from regions import split, assert_boundary
from p21_publish import publish
from p21_independent import CREDIT, MAIL, LostLease, Pending
from bifrost_p20 import ProtectedQueue


SEEDS = (21001, 21002, 21003, 21004)
SEGMENTS, ORDERS, ACTIONS = 4, 4, 32
MS = 600000


@dataclass
class Progress:
    phase: str = "unstarted"
    grant: object = None


def pause(*args, **kwargs):
    raise InterruptedError()


def advance(rng, sub, eid, state, options, operations):
    chosen = rng.randrange(100)
    if state.phase == "delivered":
        assert sub.deliver(eid, MS, **options) is None
        operations.add("duplicate")
    elif state.grant is None:
        state.grant = sub.claim(eid, MS)
        assert state.grant
        if state.phase == "unstarted":
            state.phase = "new"
        operations.add("claim")
    elif chosen < 18:
        old = state.grant
        state.grant = sub.renew(old, MS)
        fails(LostLease, lambda: sub.nack(old))
        operations.add("renew")
    elif chosen < 32:
        sub.nack(state.grant)
        state.grant = None
        operations.add("release")
    elif state.phase == "pending":
        if chosen < 50:
            fails(Pending, lambda: sub.resume(state.grant))
            operations.add("check-missing")
        else:
            assert sub.retire(state.grant, sub.attempt(eid).nonce) is None
            state.phase = "retired"
            operations.add("retire")
    elif state.phase == "confirmable":
        assert sub.resume(state.grant)
        state.phase, state.grant = "delivered", None
        operations.add("resume")
    elif chosen < 78:
        before = chosen < 55
        target, attr = (sub._flow.inbox, "consume") if before else (sub._flow, "_confirm")
        saved = getattr(target, attr)
        setattr(target, attr, pause)
        try:
            fails(InterruptedError, lambda: sub.process(state.grant, **options))
        finally:
            setattr(target, attr, saved)
        state.phase = "pending" if before else "confirmable"
        operations.add(state.phase)
    else:
        assert sub.process(state.grant, **options)
        state.phase, state.grant = "delivered", None
        operations.add("deliver")


def verify(peers, c, sub, eid, state, previous, delta):
    # Inspect raw physical keys and SQLite records independently of Worker.audit.
    stream = sub.stream
    op = sha256(b"projection21:"+stream._digest+eid).hexdigest().encode()
    suffix = op+b":0"
    prefix = c.sites[0].queue.prefix
    inner = prefix+b"event:"+suffix
    status, owner, relay, completion = peers[0](
        "BR.MGET", inner, prefix+b"delivery:"+suffix, prefix+b"relay:"+suffix, prefix+b"op:"+op)
    if state.phase == "unstarted":
        assert status is completion is None
    else:
        assert status == (b"delivered" if state.phase == "delivered" else b"pending")
        record = json.loads(completion)
        assert record[:4] == ["B16", op.decode(), op.decode(), eid.hex()]
    assert owner == (state.grant.grant.owner if state.grant else None)
    phase = {"retired": b"R", "delivered": b"D", "confirmable": b"S", "pending": b"S"}.get(state.phase)
    if phase is None:
        assert relay is None
    else:
        assert relay[:1] == phase
        assert relay[-4:] == zlib.crc32(relay[:-4]).to_bytes(4, "big")
    target = c.sites[1]
    k = b":".join(s.hex().encode() for s in (c.source, c.consumer, inner))
    if hasattr(target, "queue"):
        record, amount = peers[-1]("BR.MGET", target.queue.prefix+b"inbox:"+k,
                                   target.queue.prefix+b"data:73636f7265")
    else:
        with closing(sqlite3.connect(target.inbox.path)) as db:
            row = db.execute("SELECT record FROM relay_inbox WHERE ns=? AND k=?",
                             (target.inbox.namespace, k)).fetchone()
            record = row[0] if row else None
            row = db.execute("SELECT value FROM relay_data WHERE ns=? AND k=?",
                             (target.inbox.namespace, b"score")).fetchone()
            amount = row[0] if row else None
    landed = state.phase in ("confirmable", "delivered")
    assert (record is not None) == landed
    if landed:
        assert record == relay[17:-4]
        assert json.loads(record[:-4])[:4] == ["B17", c.source.hex(), c.consumer.hex(), inner.hex()]
    assert amount == (str(delta*(previous+int(landed))).encode() if previous or landed else None)


def model(root, port, seed):
    rng = Random(seed)
    operations = set()
    with Raw(port) as raw:
        peers = [raw]
        for n in range(SEGMENTS):
            tag = f"{seed}/{n}".encode()
            p, a, b = routes(root, [], tag=tag, peers=peers, queue_type=ProtectedQueue)
            stream = Stream.enroll(p, [a, b])
            subs = stream.subscribe(a), stream.subscribe(b)
            for order in range(ORDERS):
                eid = publish(stream, bytes([order]))
                states = Progress(), Progress()
                for step in range(ACTIONS):
                    i = rng.randrange(2)
                    state, sub = states[i], subs[i]
                    if step == 2:
                        fails(Pending, lambda: stream.confirm(eid, [a, b], MS))
                        operations.add("early-summary")
                    else:
                        advance(rng, sub, eid, state, (CREDIT, MAIL)[i], operations)
                    verify(peers, a, subs[0], eid, states[0], order, 10)
                    verify(peers, b, subs[1], eid, states[1], order, 25)
                    assert raw("BR.GET", eid) == b"pending"
                for i in range(2):
                    for _ in range(200):
                        if states[i].phase == "delivered":
                            break
                        advance(rng, subs[i], eid, states[i], (CREDIT, MAIL)[i], operations)
                    assert states[i].phase == "delivered"
                assert stream.confirm(eid, [a, b], MS)
                assert raw("BR.GET", eid) == b"delivered"
                verify(peers, a, subs[0], eid, states[0], order, 10)
                verify(peers, b, subs[1], eid, states[1], order, 25)
    print("P21 model", seed, SEGMENTS*ORDERS*ACTIONS, "steps", sorted(operations))
    return operations


def run(port):
    with TemporaryDirectory(prefix="p21-model-") as tmp, ThreadPoolExecutor(4) as pool:
        outcomes = list(pool.map(lambda seed: model(Path(tmp), port, seed), SEEDS))
        expected = {"claim", "renew", "release", "pending", "confirmable", "check-missing",
                    "retire", "resume", "deliver", "early-summary", "duplicate"}
        assert set().union(*outcomes) == expected
        return outcomes


if __name__ == "__main__":
    with valkey("backend=memory") as port:
        seen = run(port)
    if "--memory" not in sys.argv:
        with tikv() as pd:
            split(pd)
            with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port:
                assert run(port) == seen
            # TiKV may further split the populated ranges; the required
            # boundary between authorization and data must remain in place.
            assert_boundary(pd)
        print("P21 models 4096 steps passed")
