"""Binary jobs, exclusivity, bounded attempts, terminal states and scan pagination."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from module import Client as Raw, valkey
from p14_client import Client, fails
from bifrost_queue import Queue, InvalidState, LostLease
from regions import split
from stack import tikv, wait

NAME, JOB = b"{}*\0\xff", b"\xff:}\0"


def race(queues, operation):
    start = Barrier(len(queues), timeout=15)

    def run(q):
        start.wait()
        try:
            return operation(q)
        except LostLease:
            return None

    with ThreadPoolExecutor(len(queues)) as pool:
        return list(pool.map(run, queues))


def contract(tmp, ports):
    qs = [Queue(Client(tmp/f"{i}.db", port=ports[i % len(ports)]), NAME) for i in range(12)]
    q = qs[0]
    assert q.take(1000) is None
    assert sum(race(qs, lambda v: v.enqueue(JOB, b""))) == 1
    assert not q.enqueue(JOB, b"replacement") and q.state(JOB).payload == b""
    h, = [r for r in race(qs, lambda v: v.claim(JOB, 90000)) if r is not None]
    assert h.payload == b"" and h.attempt == 1
    assert q.take(90000) is None
    new, = [r for r in race(qs, lambda v: v.renew(h, 100000)) if r is not None]
    assert new.version != h.version
    fails(LostLease, lambda: q.ack(h))
    fails(LostLease, lambda: q.nack(h))
    fails(LostLease, lambda: Queue(q.client, b"other").ack(new))
    assert q.nack(new).applied
    h = q.claim(JOB, 350)
    assert h.attempt == 2
    wait(lambda: q.state(JOB).lease is None)
    last = qs[-1].claim(JOB, 60000)
    assert last.attempt == 3 and last.owner != h.owner
    for fn in (lambda: q.renew(h, 1000), lambda: q.ack(h), lambda: q.nack(h)):
        fails(LostLease, fn)
    assert q.nack(last).applied
    assert list(q.ids(dead=True, page_size=1)) == [JOB]
    assert q.state(JOB).dead == b"" and not q.enqueue(JOB, b"again")
    assert sum(race(qs, lambda v: v.redrive(JOB, limit=1))) == 1
    expired = q.claim(JOB, 350)
    wait(lambda: q.state(JOB).lease is None)
    assert q.claim(JOB, 60000) is None and q.state(JOB).dead == b""
    assert q.redrive(JOB)
    h = q.take(90000)
    fails(LostLease, lambda: q.ack(expired))
    answers = race(qs, lambda v: v.ack(h, JOB))
    assert sum(r is not None for r in answers) == 1
    done = q.state(JOB)
    assert done.result == JOB and done.payload is None and done.lease is None and done.dead is None
    assert not q.enqueue(JOB, b"repeat") and not q.redrive(JOB)
    assert not list(q.ids()) and not list(q.ids(dead=True))
    for value in (0, -1, True, 1000001):
        fails(ValueError, lambda: q.enqueue(b"invalid", b"", limit=value))
    for value in (b"", b"x"*129):
        fails(ValueError, lambda: q.state(value))
    for i in range(20):
        job = bytes([i])
        assert q.enqueue(job, b"\0"+job)
    assert set(q.ids(page_size=1)) == {bytes([i]) for i in range(20)}
    # Independent workers race on one slot. Only confirmed transitions count.
    def worker(peer):
        finished = []
        while True:
            h = peer.take(180000)
            if h is None:
                return finished
            assert h.payload == b"\0"+h.job
            assert peer.ack(h, h.payload).applied
            finished.append(h.job)
    with ThreadPoolExecutor(4) as pool:
        completed = [x for jobs in pool.map(worker, qs[:4]) for x in jobs]
    assert Counter(completed) == Counter(bytes([i]) for i in range(20))
    assert not list(q.ids()) and not any(peer.client.pending() for peer in qs)
    with Raw(ports[0]) as c:
        orphan = q._keys(b"orphan")[2]
        assert c("BR.SET", orphan, b"1/3") == "OK"
        fails(InvalidState, lambda: q.claim(b"orphan", 5000))
        assert c("BR.GET", orphan) == b"1/3"
    print("12 contenders, stale handles, dead letter, redrive, 20 exclusive completions passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p15-") as tmp, valkey("backend=memory") as p:
        contract(Path(tmp), [p])
    with TemporaryDirectory(prefix="bifrost-p15-") as tmp, tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=64") as p, valkey(f"pd_endpoints={pd}") as q:
            contract(Path(tmp), [p, q])
        assert separated()
