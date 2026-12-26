"""Business guards, arithmetic, hot keys and final-item failure."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from module import Client as Raw, valkey
from p14_client import Client, ServerError, fails
from p15_queue import Queue, LostLease, JOB, NAME
from bifrost_business import Adjust, Check, ConditionFailed, SetValue, MAX, MIN
from regions import split
from stack import tikv


def fixture(case):
    with TemporaryDirectory(prefix="p16-") as folder, valkey("backend=memory") as p:
        case(Path(folder), [p])
    with TemporaryDirectory(prefix="p16-") as folder, tikv() as pd:
        boundary = split(pd)
        with valkey(f"pd_endpoints={pd}") as p, valkey(f"pd_endpoints={pd}", "cache_entries=64") as q:
            case(Path(folder), [p, q])
        assert boundary()


def values(q, *names):
    return [r[0] for r in q.client.read("BR.MGETV", *map(q.business_key, names))]


def check(folder, ports):
    q = Queue(Client(folder/"test", port=ports[0]), NAME)
    assert q.enqueue(JOB, b"order")
    h = q.claim(JOB, 600000)
    order, stock, points = b"state", b"stock", b"points"
    changes = (SetValue(order, b"paid", None), Adjust(stock, -1, minimum=0), Adjust(points, 100))
    initial = q.state(JOB)
    with Raw(ports[-1]) as c:
        for amount in [0, b"01", b"-0", b"+1", MIN, str(MAX+1), b"1.2", b""]:
            assert c("BR.SET", q.business_key(stock), amount) == "OK"
            fails(ConditionFailed, lambda: q.ack(h, changes=changes))
            assert values(q, order, points) == [None, None] and q.state(JOB) == initial
        assert c("BR.SET", q.business_key(stock), 1, "PX", 900000) == "OK"
        fails(ConditionFailed, lambda: q.ack(h, changes=changes+(Check(b"last", b"wrong"),)))
        fails(ValueError, lambda: q.ack(h, changes=changes+(Check(stock, b"1"),)))
        assert values(q, order, stock, points) == [None, b"1", None] and q.state(JOB) == initial
        assert c("BR.HSET", q.business_key(b"last"), 1, 1) == 1
        fails(ServerError, lambda: q.ack(h, changes=changes+(SetValue(b"last", b"v"),)))
        assert c("BR.DEL", q.business_key(b"last")) == 1
        assert values(q, order, stock, points) == [None, b"1", None] and q.state(JOB) == initial
        reply = q.ack(h, b"ok", changes=changes+(Check(b"last", None),))
        assert reply.applied and len(reply.versions) == 9
        assert values(q, order, stock, points) == [b"paid", b"0", b"100"]
        assert q.state(JOB).result == b"ok" and 0 < c("BR.PTTL", q.business_key(stock)) <= 900000
        fails(LostLease, lambda: q.ack(h, b"second", changes=changes))
        assert c("BR.SET", q.business_key(stock), 1) == "OK"

    workers = [Queue(Client(folder/str(i), port=ports[i % len(ports)]), NAME) for i in range(12)]
    for i in range(12):
        assert q.enqueue(bytes([i]), b"purchase")
    start = Barrier(12)

    def purchase(i):
        peer = workers[i]
        lease = peer.claim(bytes([i]), 600000)
        start.wait(15)
        try:
            return peer.ack(lease, b"ok", changes=changes[1:]).applied
        except ConditionFailed:
            return False

    with ThreadPoolExecutor(12) as pool:
        applied = list(pool.map(purchase, range(12)))
    assert sum(applied) == 1 and values(q, stock, points) == [b"0", b"200"]
    for i, success in enumerate(applied):
        state = q.state(bytes([i]))
        assert (state.result == b"ok") == success and (state.lease is None) == success
    print("Atomic completion, failed final guard, integer limits and 12 buyers passed")


if __name__ == "__main__":
    fixture(check)
