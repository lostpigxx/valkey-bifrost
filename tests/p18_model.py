"""Independent marker, balance and admission model over real protocol operations."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import struct
import zlib

from module import Client as Raw, valkey
from p16_model import Session
from p18_guard import publish, Relay, intercept, fails, OPTIONS, Isolated
from p18_control import Control, ROUTE, Queue
from bifrost_recovery import inspect, resolve
from regions import split, assert_boundary
from stack import tikv

SEEDS = (18001, 18002, 18003, 18004)
WIDTH = 250


def stamp(raw):
    assert zlib.crc32(raw[:-4]).to_bytes(4, "big") == raw[-4:]
    magic, dataset, generation, revision, nonce = struct.unpack(">4s16sQQ16s", raw[:-4])
    assert magic == b"DS18"
    return dataset, generation, revision, nonce


def segment(root, tag, rng, raw, src, target):
    c = Control(root/tag.decode(), Queue(src, tag+b"s"), Queue(target, tag+b"t"), **ROUTE)
    c.provision()
    w = Relay(c)
    eid = publish(w.queue)
    assert w.deliver(eid, 30000, **OPTIONS)
    key = w.queue.business_key(b"balance")
    left, right = [s.queue.prefix+b"dataset18" for s in c.sites]
    score = c.sites[1].queue.business_key(b"score")
    first = [stamp(raw("BR.GET", k))[0] for k in (left, right)]
    generation, revision, value = 1, 6, None
    pending = landed = frozen = False
    n, old = 0, None
    operations = set()
    for i in range(WIDTH):
        x = rng.randrange(100)
        if frozen:
            if pending and not landed and x < 30:
                assert raw(*frame)[0] == 1
                revision, value, landed = revision+1, proposed, True
                operations.add("last-arrival")
            else:
                old_worker = w
                plan = c.preview()["plan"]
                generation, revision = generation+1, revision+1
                assert c.rotate(plan) == generation
                fails(Isolated, lambda: old_worker.lookup(eid))
                if pending and not landed:
                    assert raw(*frame) == [0, []]
                    operations.add("late-rejected")
                pending = landed = frozen = False
                w = Relay(c)
                operations.add("rotated")
        elif pending:
            report = inspect(c)
            assert report.outcome == ("committed" if landed else "pending")
            if x < 22:
                c.freeze()
                frozen = True
            elif landed:
                resolve(c, report)
                pending = landed = False
                operations.add("settled")
            elif x < 78:
                assert raw(*frame)[0] == 1
                revision, value, landed = revision+1, proposed, True
                operations.add("arrived")
            else:
                fails(Isolated, lambda: resolve(c, report))
                operations.add("unknown")
        elif x < 4:
            c.freeze()
            frozen = True
            operations.add("freeze")
        elif x < 14:
            assert inspect(c).outcome == "clear" and w.audit(eid) == "delivered"
            operations.add("audit")
        else:
            client = w.queue.client
            before, version = client.read("BR.GETV", key)
            assert before == value
            n += 1
            proposed = str(n).encode()
            if old is not None and old != version and x < 32:
                assert not client.applyv((key, old, "SET", b"stale"), label=b"stale").applied
                operations.add("conflict")
            else:
                old = version

                def submit():
                    return client.applyv((key, version, "SET", proposed), label=b"adjust")
                if x < 54:
                    frame = intercept(c.sites[0], submit)
                    pending = True
                    operations.add("prepare")
                else:
                    assert submit().applied
                    revision, value = revision+1, proposed
                    operations.add("commit")
        a, current = raw("BR.MGET", left, key)
        b, points = raw("BR.MGET", right, score)
        assert stamp(a)[:3] == (first[0], generation, revision)
        assert stamp(b)[:3] == (first[1], generation, generation)
        assert current == value and points == b"10"
        state = c.current()[0]
        assert state["mode"] == ("frozen" if frozen else "active")
        assert state["generation"] == generation
        assert bool(state["sides"][0]["pending"]) == pending
        assert stamp(bytes.fromhex(state["sides"][0]["stamp"]))[2] == revision-int(landed)
    return operations, revision, generation


def model(root, port, seed, chunks):
    rng = Random(seed)
    seen, writes, generations = set(), 0, 0
    with Raw(port) as raw, Raw(port) as peer:
        src = Session(root/f"s{seed}", peer)
        target = Session(root/f"t{seed}", peer)
        for j in range(chunks):
            ops, n, g = segment(root, f"{seed}-{j}".encode(), rng, raw, src, target)
            seen.update(ops)
            writes += n
            generations += g
            if j % 10 == 9:
                print("P18 model", seed, WIDTH*(j+1), "checked")
    assert len(seen) == 11, seen
    print("P18 model", seed, chunks*WIDTH, "revisions", writes, "generations", generations, "passed")
    return writes, generations


def run(port, seeds=SEEDS, chunks=50):
    with TemporaryDirectory(prefix="p18-model-") as tmp, ThreadPoolExecutor(len(seeds)) as pool:
        return list(pool.map(lambda seed: model(Path(tmp), port, seed, chunks), seeds))


if __name__ == "__main__":
    with valkey("backend=memory") as port:
        observed = run(port)
    with tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port:
            assert run(port) == observed
        assert_boundary(pd)
    print("P18 model total", 2*len(SEEDS)*50*WIDTH, "steps passed")
