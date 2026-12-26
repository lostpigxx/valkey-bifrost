"""Independent cross-slot state model. Check the raw source and target on every step."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import zlib

from module import Client as Raw, valkey
from p10_model import assert_boundary
from p16_model import Session
from p17_relay import (Queue, Worker, Inbox, make, publish, slot, Adjust, fails, Pending,
                       Retired, LostLease, OperationConflict)
from regions import split
from stack import tikv

STEPS = 12500
SEEDS = range(17001, 17005)


class Pause(Inbox):
    def consume(self, intent, attempt):
        if self.commit:
            super().consume(intent, attempt)
        raise InterruptedError()


def body(raw):
    assert zlib.crc32(raw[:-4]).to_bytes(4, "big") == raw[-4:]
    return raw[:-4]


def model(path, port, seed):
    rng = Random(seed)
    source, destination = f"shop{seed}".encode(), f"bonus{seed}".encode()
    sp, dp = [b"{bfq:"+v.hex().encode()+b"}:" for v in (source, destination)]
    score = dp+b"data:73636f7265"
    total = jobs = delivered = 0
    phase = "start"
    seen = set()
    with Raw(port) as s, Raw(port) as t, Raw(port) as audit:
        src = Queue(Session(path/f"s{seed}", s), source)
        dst = Queue(Session(path/f"t{seed}", t), destination)
        assert slot(src) != slot(dst)
        w = make(src, dst)
        paused = Worker(src, Pause(dst), source=b"store", consumer=b"credit")
        box = src.outbox
        for i in range(STEPS):
            seen.add(phase)
            choice = rng.randrange(10)
            if phase == "start":
                jobs += 1
                job = jobs.to_bytes(4, "big")
                amount = rng.randint(1, 50)
                args = dict(changes=[Adjust(b"score", amount)], result=job)
                suffix = job.hex().encode()+b":0"
                eid = sp+b"event:"+suffix
                assert publish(src, job) == eid
                skeys = [eid, sp+b"delivery:"+suffix, sp+b"relay:"+suffix, sp+b"data:6f7264657273"]
                marker = dp+b"inbox:73746f7265:637265646974:"+eid.hex().encode()
                h = retired = None
                phase = "new"
            elif phase == "delivered":
                assert box.claim(eid, 60000) is None
                if choice < 5:
                    assert w.lookup(eid).result == job
                else:
                    fails(OperationConflict, lambda: w.deliver(eid, 60000, changes=args["changes"]))
            elif h is None:
                h = box.claim(eid, 60000)
                assert h is not None
            elif choice == 0:
                old, h = h, box.renew(h, 60000)
                fails(LostLease, lambda: w.process(old, **args))
            elif choice == 1:
                assert box.nack(h).applied
                fails(LostLease, lambda: w.process(h, **args))
                h = None
            elif phase in ("new", "retired"):
                if retired:
                    fails(Retired, lambda: w.inbox.consume(retired.intent, retired.nonce))
                if choice < 8:
                    paused.inbox.commit = choice >= 5
                    fails(InterruptedError, lambda: paused.process(h, **args))
                    if paused.inbox.commit:
                        total += amount
                        phase = "confirmable"
                    else:
                        phase = "pending"
                else:
                    assert w.process(h, **args).result == job
                    h = None
                    total += amount
                    delivered += 1
                    phase = "delivered"
            elif phase == "pending":
                if choice < 4:
                    fails(Pending, lambda: w.process(h, **args))
                elif choice < 7:
                    retired = w.attempt(eid)
                    assert w.retire(h, retired.nonce) is None
                    phase = "retired"
                else:
                    prev = w.attempt(eid)
                    assert w.inbox.consume(prev.intent, prev.nonce).result == job
                    total += amount
                    phase = "confirmable"
            elif phase == "confirmable":
                if choice < 4:
                    prev = w.attempt(eid)
                    assert w.inbox.consume(prev.intent, prev.nonce).result == job
                else:
                    assert w.resume(h).result == job
                    h = None
                    delivered += 1
                    phase = "delivered"
            status, owner, attempt, count = audit("BR.MGET", *skeys)
            record, balance = audit("BR.MGET", marker, score)
            assert int(count) == jobs and int(balance or b"0") == total, (seed, i, phase)
            assert status == (b"delivered" if phase == "delivered" else b"pending")
            assert owner == (h.owner if h else None)
            if phase == "new":
                assert attempt is None
            else:
                raw = body(attempt)
                assert raw[:1] == {"retired": b"R", "delivered": b"D"}.get(phase, b"S")
                expected = ["B17", b"store".hex(), b"credit".hex(), eid.hex(), b"paid".hex(),
                            job.hex(), [["add", b"score".hex(), amount, -(2**63), 2**63-1]], job.hex()]
                assert json.loads(body(raw[17:])) == expected
            if phase in ("confirmable", "delivered"):
                assert record == raw[17:]
            else:
                assert record is None
            if i % 97 == 0:
                assert w.audit(eid) == phase
            if phase == "delivered" and rng.randrange(3):
                phase = "start"
        assert len(seen) == 6 and delivered > 0 and not src.client.pending() and not dst.client.pending()
        print("Relay model", seed, "steps", STEPS, "delivered", delivered, "score", total, "passed")


def run(root, ports):
    with ThreadPoolExecutor(len(SEEDS)) as pool:
        list(pool.map(lambda seed: model(root, ports[seed % len(ports)], seed), SEEDS))


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p17-model-") as tmp, valkey("backend=memory") as port:
        run(Path(tmp), [port])
    with TemporaryDirectory(prefix="p17-model-") as tmp, tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=32") as a, valkey(f"pd_endpoints={pd}") as b:
            run(Path(tmp), [a, b])
        assert_boundary(pd)
    print("Relay model total", 2*STEPS*len(SEEDS), "steps passed")
