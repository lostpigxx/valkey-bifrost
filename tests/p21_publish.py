"""One-transaction publication, action budget, invalid and duplicate operations."""
from p21_stream import routes, Stream, both, fails, Isolated, lost, answer, Unresolved, inspect, resolve
from bifrost_business import Event, Adjust, SetValue, Check, ConditionFailed, OperationConflict


def publish(stream, job=b"order\xff", *, events=None):
    q = stream.queue
    assert q.enqueue(job, b"order")
    lease = q.claim(job, 60000)
    stream.complete(lease, operation_id=job, events=events or [Event(b"paid", job)],
                    changes=() if events and len(events) == 2 else [Adjust(b"orders", 1)], result=b"paid")
    return q.outbox.event_id(job, 0)


def check(root, ports):
    p, a, b = routes(root, ports)
    stream = Stream.enroll(p, [a, b])
    q = stream.queue
    for key in (b"\0p21:roster", b"\0p21:ready"):
        fails(ValueError, lambda: q.enqueue(key, b"bad"))
    job = bytes(range(128))
    assert q.enqueue(job, b"invoice")
    h = q.claim(job, 60000)
    events = (Event(b"paid", b"\x00\xff"), Event(b"audit", b""))
    before = p.current()
    calls = [dict(events=[]), dict(events=events, changes=[Adjust(b"n", 1)]),
             dict(events=[events[0]]*3), dict(events=[Event(b"paid", bytes(524000))])]
    for params in calls:
        fails(ValueError, lambda: stream.complete(h, operation_id=job, **params))
    fails(Isolated, lambda: q.ack(h))
    fails(ValueError, lambda: stream.complete(h, operation_id=b"\0p21:ready", events=events))
    assert p.current() == before
    fails(ConditionFailed, lambda: stream.complete(
        h, operation_id=job, events=events[:1], changes=[SetValue(b"orders", b"9"), Check(b"n", b"0")]))
    assert q.lookup(job) is None and not list(stream.pending())
    assert q.client.read("BR.GETV", q.business_key(b"orders"))[0] is None
    # All 12 keys, including the roster and P18 marker, commit together.
    with answer(p.sites[0].queue.client, lost):
        ticket = fails(Unresolved, lambda: q.complete(h, operation_id=job, events=events)).ticket
    report = inspect(p)
    assert report.outcome == "committed"
    resolve(p, report)
    result = q.recover_complete(ticket)
    assert result.events == events
    assert set(stream.pending(page_size=1)) == {q.outbox.event_id(job, i) for i in range(2)}
    assert q.audit(job) == (result, ("pending", "pending"))
    assert q.complete(h, operation_id=job, events=events) == result
    fails(OperationConflict, lambda: q.complete(h, operation_id=job, events=events[::-1]))
    assert all(not list(stream._open(c).box.pending()) for c in (a, b))
    print("P21 full atomic publication, rejected over-limit, lost reply, binary two-event recovery passed")


if __name__ == "__main__":
    both(check)
