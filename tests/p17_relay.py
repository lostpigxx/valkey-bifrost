"""One event, two independently committed slots, even across a pre-ACK failure."""
from binascii import crc_hqx

from module import Client as Raw
from p16_business import fixture, values
from p15_queue import Queue, LostLease
from p14_client import Client, fails
from bifrost_inbox import Inbox, Event, OperationConflict, Retired
from bifrost_business import Adjust, Check, ConditionFailed
from bifrost_relay import Worker, Pending, InvalidState

CHANGE = (Adjust(b"score", 10),)
OPTIONS = dict(changes=CHANGE, result=b"yes")


def make(source, target, **kwargs):
    return Worker(source, Inbox(target), source=b"store", consumer=b"credit", **kwargs)


def publish(q, job=b"a"):
    assert q.enqueue(job, b"order")
    q.complete(q.claim(job, 300000), operation_id=job, changes=[Adjust(b"orders", 1)],
               events=[Event(b"paid", job)], result=b"paid")
    return q.outbox.event_id(job, 0)


def slot(q):
    return crc_hqx(q.prefix[1:-2], 0) % 16384


def pair(folder, ports):
    source = Queue(Client(folder/"src", port=ports[0]), b"orders")
    target = Queue(Client(folder/"dst", port=ports[-1]), b"points")
    assert slot(source) != slot(target)
    return source, target


def check(folder, ports):
    source, target = pair(folder, ports)
    w = make(source, target)
    box = source.outbox
    eid = publish(source)
    with Raw(ports[0]) as raw:
        assert raw("BR.MGET", eid, target.business_key(b"score")).startswith("-CROSSSLOT")
    record = w.deliver(eid, 60000, **OPTIONS)
    assert w.inbox.lookup(record.key) == record and record.result == b"yes"
    assert box.state(eid).delivered and w.deliver(eid, 60000, **OPTIONS) is None
    assert values(target, b"score") == [b"10"]
    eid = publish(source, b"b")
    d = box.claim(eid, 60000)
    other = make(source, Queue(target.client, b"other"))
    fails(OperationConflict, lambda: other.process(d, **OPTIONS))
    guarded = CHANGE+(Check(b"allow", b"1"),)
    fails(ConditionFailed, lambda: w.process(d, changes=guarded))
    a = w._load(eid)[0]
    assert a.phase == b"S" and w.inbox.lookup(a.intent.key) is None
    fails(Pending, lambda: w.process(d, changes=guarded))
    fails(Pending, lambda: w.resume(d))
    fails(OperationConflict, lambda: w.process(d, **OPTIONS))
    fails(InvalidState, lambda: w.retire(d, bytes(16)))
    assert w.retire(d, a.nonce) is None
    with Raw(ports[-1]) as raw:
        assert raw("BR.SET", target.business_key(b"allow"), 1) == "OK"
    fails(Retired, lambda: w.inbox.consume(a.intent, a.nonce))
    assert w.process(d, changes=guarded) == a.intent
    fails(LostLease, lambda: w.resume(d))
    assert values(target, b"score") == [b"20"] and box.state(eid).delivered
    print("Cross-slot delivery, route binding, pending, explicit retirement and delayed old writer passed")


if __name__ == "__main__":
    fixture(check)
