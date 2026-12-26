"""Persistent business identity is independent of each submission's receipt."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from module import Client as Raw
from p14_client import Client, fails
from p15_queue import Queue, JOB, NAME
from p16_business import fixture, values
from bifrost_business import Adjust, OperationConflict, InvalidRecord, SetValue


def check(folder, ports):
    peers = [Queue(Client(folder/f"journal-{i}", port=ports[i % len(ports)]), NAME) for i in range(12)]
    q = peers[0]
    op = b"order\0\xff"
    assert q.enqueue(JOB, b"retry")
    h = q.claim(JOB, 300000)
    changes = [Adjust(b"credits", 100), SetValue(b"order", b"paid", None)]
    barrier = Barrier(12)

    def attempt(peer):
        barrier.wait(10)
        return peer.complete(h, operation_id=op, changes=changes, result=b"ok")

    with ThreadPoolExecutor(12) as pool:
        results = list(pool.map(attempt, peers))
    saved = q.lookup(op)
    assert saved is not None and results == [saved]*12 and saved.result == b"ok"
    assert values(q, b"order", b"credits") == [b"paid", b"100"]
    assert q.state(JOB).result == b"ok"
    for wrong in [changes[::-1], changes[:1], [Adjust(b"credits", 101), changes[1]]]:
        fails(OperationConflict, lambda: q.complete(h, operation_id=op, changes=wrong, result=b"ok"))
    fails(OperationConflict, lambda: q.complete(h, operation_id=op, changes=changes, result=b""))
    assert q.enqueue(b"other", b"payload")
    other = q.claim(b"other", 300000)
    fails(OperationConflict, lambda: q.complete(other, operation_id=op, changes=changes, result=b"ok"))
    assert q.state(b"other").lease == other.owner
    fails(ValueError, lambda: q.complete(other, operation_id=b"big", result=bytes(600000)))
    assert q.lookup(b"big") is None
    q.complete(other, operation_id=b"next", changes=[Adjust(b"credits", 10)])
    assert q.complete(h, operation_id=op, changes=changes, result=b"ok") == saved
    assert values(q, b"credits") == [b"110"]
    with Raw(ports[0]) as raw:
        assert raw("BR.SET", q._operation_key(op), b"[]") == "OK"
        fails(InvalidRecord, lambda: q.lookup(op))
        fails(InvalidRecord, lambda: q.complete(h, operation_id=op))
    print("12 requesters shared one business outcome, changed arguments and corrupt state rejected")


if __name__ == "__main__":
    fixture(check)
