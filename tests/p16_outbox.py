"""Every event is part of the producer commit. External and in-slot dedup."""
import sqlite3

from module import Client as Raw
from p14_client import Client, fails
from p15_queue import Queue, LostLease, JOB, NAME, race
from p16_business import fixture, values
from bifrost_business import Adjust, Check, ConditionFailed, Event, OperationConflict
from stack import wait

OP = b"op:\x00\xff"
EVENTS = (Event(b"paid", b""), Event(b"paid", b"\xff"))


def check(folder, ports):
    peers = [Queue(Client(folder/f"p{i}", port=ports[i % len(ports)]), NAME) for i in range(12)]
    q = peers[0]
    assert q.enqueue(JOB, b"payload")
    h = q.claim(JOB, 600000)
    book = q.outbox
    a, b = (book.event_id(OP, i) for i in range(2))
    assert a != b and book.state(a) is None
    inc = Adjust(b"orders", 1)
    fails(ValueError, lambda: q.complete(h, operation_id=OP, changes=[inc], events=EVENTS*2))
    fails(ConditionFailed, lambda: q.complete(h, operation_id=OP, changes=[inc, Check(b"x", b"v")],
                                              events=EVENTS))
    assert not list(book.pending()) and q.lookup(OP) is None and values(q, b"orders") == [None]
    # A reserved delivery key appearing before the producer commit must block the whole write.
    with Raw(ports[0]) as raw:
        orphan = book._keys(b)[0][0]
        assert raw("BR.SET", orphan, b"stale") == "OK"
        fails(ConditionFailed, lambda: q.complete(h, operation_id=OP, changes=[inc], events=EVENTS))
        assert q.state(JOB).lease == h.owner and values(q, b"orders") == [None]
        assert raw("BR.DEL", orphan) == 1
    options = dict(operation_id=OP, events=EVENTS, result=b"ok", changes=[inc])
    commits = race(peers, lambda peer: peer.complete(h, **options))
    assert commits == [q.lookup(OP)]*12 and values(q, b"orders") == [b"1"]
    assert sorted(book.pending(page_size=1)) == [a, b]
    fails(OperationConflict, lambda: q.complete(h, **{**options, "events": EVENTS[::-1]}))
    delivery, = [d for d in race(peers, lambda peer: peer.outbox.claim(a, 600000)) if d]
    assert delivery.event == EVENTS[0]
    renewed = book.renew(delivery, 600000)
    fails(LostLease, lambda: book.ack(delivery))
    fails(ConditionFailed, lambda: book.ack(renewed, changes=[Adjust(b"consumed", -1, minimum=0)]))
    assert not book.state(a).delivered and values(q, b"consumed") == [None]
    answers = race(peers, lambda peer: peer.outbox.ack(renewed, changes=[Adjust(b"consumed", 1)]))
    assert sum(x is not None for x in answers) == 1
    assert values(q, b"consumed") == [b"1"] and book.state(a).delivered
    # One durable consumer insert, then a simulated crash before ACK, then redelivery.
    first = book.claim(b, 500)
    assert first.event == EVENTS[1]
    db = sqlite3.connect(folder/"external")
    try:
        db.execute("CREATE TABLE inbox(id BLOB PRIMARY KEY, body BLOB)")
        with db:
            assert db.execute("INSERT INTO inbox VALUES(?,?)", (b, first.event.payload)).rowcount == 1
        wait(lambda: book.state(b).owner is None)
        second = peers[-1].outbox.claim(b, 600000)
        assert second.owner != first.owner and second.event_id == first.event_id
        fails(LostLease, lambda: book.nack(first))
        assert book.nack(second).applied
        third = book.claim(b, 600000)
        with db:
            assert db.execute("INSERT OR IGNORE INTO inbox VALUES(?,?)",
                              (third.event_id, third.event.payload)).rowcount == 0
        assert book.ack(third).applied and db.execute("SELECT * FROM inbox").fetchall() == [(b, b"\xff")]
    finally:
        db.close()
    assert not list(book.pending()) and book.claim(a, 600000) is None
    assert q.complete(h, **options) == commits[0] and not list(book.pending())
    print("Atomic publish, concurrent consumption, redelivery and SQLite consumer dedup passed")


if __name__ == "__main__":
    fixture(check)
