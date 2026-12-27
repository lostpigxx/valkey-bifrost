"""One bad consumer must not confirm or prevent publication to another."""
from p21_stream import routes, Stream, both, fails, Isolated, lost, answer, Unresolved, inspect, resolve
from p21_publish import publish, Event, Adjust, Check, ConditionFailed, OperationConflict, SetValue
from p18_guard import score
from bifrost_queue import LostLease
from bifrost_relay import Pending
from stack import wait

CREDIT = dict(changes=(Adjust(b"score", 10),), result=b"credit")
MAIL = dict(changes=(Adjust(b"score", 25),), result=b"notify")


def check(root, ports):
    p, a, b = routes(root, ports)
    stream = Stream.enroll(p, [a, b])
    x, y = (stream.subscribe(c) for c in (a, b))
    eid = publish(stream)
    assert x.audit(eid) == y.audit(eid) == "unstarted"
    assert x.lookup(eid) is y.lookup(eid) is None
    assert list(x.pending()) == list(y.pending()) == [eid]
    assert all(inspect(c).outcome == "clear" for c in (p, a, b))
    fails(ValueError, lambda: x.deliver(eid, 1, changes=[SetValue(bytes([i]), b"") for i in range(10)]))
    assert x.audit(eid) == "unstarted"
    first = x.claim(eid, 60000)
    assert first and x.claim(eid, 60000) is None
    fails(LostLease, lambda: y.process(first, **MAIL))
    second = y.claim(eid, 60000)
    assert second and first.grant.owner != second.grant.owner
    fails(LostLease, lambda: x.nack(second))
    renewed = x.renew(first, 60000)
    fails(LostLease, lambda: x.process(first, **CREDIT))
    # Failed conditional target operation leaves one attempt unresolved in the source.
    failed = dict(changes=[Check(b"never", b"present")])
    fails(ConditionFailed, lambda: x.process(renewed, **failed))
    assert x.audit(eid) == "pending" and score(a) is None
    assert y.process(second, **MAIL) and score(b) == b"25"
    assert not y.deliver(eid, 60000, **MAIL) and y.audit(eid) == "delivered"
    assert list(stream.pending()) == list(x.pending()) == [eid] and not list(y.pending())
    fails(Pending, lambda: x.resume(renewed))
    fails(OperationConflict, lambda: x.process(renewed, **CREDIT))
    assert x.retire(renewed, x.attempt(eid).nonce) is None
    assert x.audit(eid) == "retired" and y.audit(eid) == "delivered"
    x.nack(renewed)
    assert x.claim(eid, 60)
    key = x._projection(eid)[1]
    wait(lambda: x._flow.box.state(key).owner is None)
    with answer(a.sites[0].queue.client, lost):
        ticket = fails(Unresolved, lambda: x.claim(eid, 60000)).ticket
    assert inspect(a).outcome == "committed" and y.audit(eid) == "delivered"
    resolve(a, inspect(a))
    recovered = x.recover(eid, ticket)
    assert recovered
    x.nack(recovered)
    fails(LostLease, lambda: x.recover(eid, ticket))
    # Handle two events from the same operation in opposite orders.
    one = publish(stream, b"two", events=[Event(b"X", b"\0"), Event(b"Y", b"\xff")])
    two = stream.queue.outbox.event_id(b"two", 1)
    for sub, order, options in [(x, (one, two), CREDIT), (y, (two, one), MAIL)]:
        for event in order:
            assert sub.deliver(event, 60000, **options)
            assert sub.lookup(event).event == stream._source(event)[0]
            assert sub.audit(event) == "delivered"
    assert (score(a), score(b)) == (b"20", b"75")
    print("P21 independent subscription leases, failed target, stale grants and opposite orders passed")


if __name__ == "__main__":
    both(check)
