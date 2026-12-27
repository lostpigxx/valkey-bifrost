"""Only a complete original roster can authorize an aggregate acknowledgement."""
from p21_stream import routes, Stream, both, fails, Isolated, lost, answer, Unresolved, inspect, resolve, Raw
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, Pending
from p18_guard import intercept
from stack import wait


def check(root, ports):
    p, a, b = routes(root, ports)
    stream = Stream.enroll(p, [a, b])
    x, y = [stream.subscribe(c) for c in (a, b)]
    eid = publish(stream)
    saved = p.current()
    assert stream.report(eid, [b, a]) == {a.consumer: "unstarted", b.consumer: "unstarted"}
    assert x.deliver(eid, 60000, **CREDIT)
    for peers in ([a], [b], [a, a], [a, b, a], [p, b]):
        fails(Isolated, lambda: stream.confirm(eid, peers, 60000))
    fails(Pending, lambda: stream.confirm(eid, [b, a], 60000))
    assert stream.report(eid, [a, b]) == {a.consumer: "delivered", b.consumer: "unstarted"}
    assert p.current() == saved and not stream.queue.outbox.state(eid).delivered
    assert y.deliver(eid, 60000, **MAIL)
    # Lose the aggregation target reply, settle only its control state, then finish the ACK.
    with answer(p.sites[1].queue.client, lost):
        ticket = fails(Unresolved, lambda: stream.confirm(eid, [a, b], 250)).ticket
    assert inspect(p).outcome == "committed"
    resolve(p, inspect(p))
    assert p.sites[1].queue.client.resolve(ticket.id).applied
    wait(lambda: stream.queue.outbox.state(eid).owner is None)
    assert stream.audit(eid, [a, b]) == "confirmable"
    saved = (a.current(), b.current(), p.sites[1].read())
    assert Stream(p).confirm(eid, [b, a], 60000)
    assert stream.audit(eid, [a, b]) == "delivered"
    final = p.current()
    assert stream.confirm(eid, [a, b], 60000) and p.current() == final
    assert (a.current(), b.current(), p.sites[1].read()) == saved
    assert not list(stream.pending()) and (score(a), score(b)) == (b"10", b"25")

    two = publish(stream, b"order2")
    for sub, opts in ((x, CREDIT), (y, MAIL)):
        assert sub.deliver(two, 60000, **opts)
    frame = intercept(p.sites[1], lambda: stream.confirm(two, [a, b], 500))
    assert inspect(p).outcome == "pending"
    p.freeze()
    p.rotate(p.preview()["plan"])
    stream = Stream(p)
    wait(lambda: stream.queue.outbox.state(two).owner is None)
    fails(Pending, lambda: stream.confirm(two, [a, b], 60000))
    assert stream.audit(two, [a, b]) == "pending"
    nonce = stream.attempt(two).nonce
    fails(Isolated, lambda: stream.retire(two, [a, b], b"wrong", 60000))
    assert not stream.retire(two, [a, b], nonce, 60000)
    assert stream.audit(two, [a, b]) == "retired"
    with Raw(ports[-1]) as raw:
        assert raw(*frame) == [0, []]
    assert stream.confirm(two, [a, b], 60000)
    assert not list(stream.pending()) and (score(a), score(b)) == (b"20", b"50")
    # An externally deleted receipt invalidates the aggregate even when its ACK persists.
    fails(Isolated, lambda: x.lookup(eid))
    x = stream.subscribe(a)
    marker = x._flow.inbox.marker(x.lookup(eid).key)
    with Raw(ports[-1]) as raw:
        assert raw("BR.DEL", marker) == 1
    fails(Isolated, lambda: stream.confirm(eid, [a, b], 60000))
    print("P21 all-member proof, lost summary, explicit retirement and receipt mismatch passed")


if __name__ == "__main__":
    both(check)
