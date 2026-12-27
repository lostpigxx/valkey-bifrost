"""P21 has no event-specific roster. Overwriting its sole roster destroys evidence."""
from p21_stream import routes, Stream, both, Isolated, fails
from p21_independent import publish, CREDIT, score
from bifrost_subscriptions import _manifest, _identity, _ROSTER, _record, business
from bifrost_p20 import ProtectedQueue


def check(root, ports):
    p, a, b = routes(root, ports, queue_type=ProtectedQueue)
    s = Stream.enroll(p, [a,b])
    eid = publish(s)
    assert s.subscribe(a).deliver(eid, 60000, **CREDIT)
    assert s.report(eid, [b,a])[b.consumer] == "unstarted"
    fails(Isolated, lambda: s.confirm(eid, [a], 60000))
    # Simulate an operator replacing BOTH terminal records under a valid DS18 update.
    q = s.queue
    record = _record(_ROSTER, _manifest(_identity(p), [_identity(a)]))
    terms = []
    for key, value in ((q._keys(_ROSTER)[3],record.result),
                       (q._operation_key(_ROSTER),business.encode(record))):
        terms.append((key, q.client.read("BR.GETV", key)[1], "SET", value))
    assert q.client.applyv(*terms, label=b"overwrite").applied
    fails(Isolated, lambda: Stream(p))
    fails(Isolated, lambda: s.confirm(eid, [a,b], 60000))
    assert not q.outbox.state(eid).delivered and (score(a),score(b)) == (b"10",None)
    print("P21 replacement isolated, original publication still outstanding")


if __name__ == "__main__":
    both(check)
