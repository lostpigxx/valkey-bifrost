"""Multiple logical stores may produce the same binary event ID. Keep them isolated."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

from p14_client import Unresolved
from p17_inbox import KEY, INTENT, ATTEMPT
from p17_relay import (Client, Queue, Inbox, make, pair, publish, CHANGE, OPTIONS,
                       Adjust, Event, OperationConflict, fixture, values, fails)


def race(boxes, intents):
    barrier = Barrier(len(boxes), timeout=15)

    def run(i):
        barrier.wait()
        try:
            return boxes[i].consume(intents[i], bytes([i])*16)
        except OperationConflict:
            return None

    with ThreadPoolExecutor(len(boxes)) as pool:
        return list(pool.map(run, range(len(boxes))))


def check(folder, ports):
    boxes = [Inbox(Queue(Client(folder/f"client{i}", port=ports[i % len(ports)]), b"dest"))
             for i in range(12)]
    box = boxes[0]
    assert race(boxes, [INTENT]*12) == [INTENT]*12
    assert values(box.queue, b"score", b"last") == [b"10", b"ok"]
    key = replace(KEY, source=b"another")
    a = replace(INTENT, key=key, changes=CHANGE)
    b = replace(a, event=Event(b"paid", b"second"), changes=[Adjust(b"score", 100)])
    replies = race(boxes, [a, b]*6)
    winner = box.lookup(key)
    assert winner in (a, b) and replies.count(winner) == replies.count(None) == 6
    saved = 20 if winner == a else 110
    c = replace(a, key=replace(KEY, consumer=b"another"))
    assert box.consume(c, ATTEMPT) == c
    assert values(box.queue, b"score") == [str(saved+10).encode()]
    assert box.lookup(KEY) == INTENT

    class Lost(Client):
        def _request(self, parts):
            reply = super()._request(parts)
            if parts[0] == b"BR.APPLYV":
                raise TimeoutError()
            return reply

    late = replace(a, key=replace(KEY, event_id=b"late"))
    lost = Inbox(Queue(Lost(folder/"lost", port=ports[0]), b"dest"))
    ticket = fails(Unresolved, lambda: lost.consume(late, ATTEMPT)).ticket
    recovered = Inbox(Queue(Client(folder/"lost", port=ports[-1]), b"dest"))
    fails(ValueError, lambda: recovered.recover(a, ticket))
    assert recovered.recover(late, ticket) == late
    assert recovered.lookup(late.key) == late and not recovered.client.pending()
    assert values(box.queue, b"score") == [str(saved+20).encode()]
    src, dst = pair(folder, ports)
    w = make(src, dst)
    eid = publish(src)
    assert w.attempt(eid) is None and w.lookup(eid) is None
    record = w.deliver(eid, 60000, **OPTIONS)
    assert w.lookup(eid) == record == w.attempt(eid).intent
    fails(OperationConflict, lambda: w.deliver(eid, 60000, changes=CHANGE))
    assert values(dst, b"score") == [b"10"]
    print("12 concurrent consumers, conflicting amounts, origin isolation and read-only recovery passed")


if __name__ == "__main__":
    fixture(check)
