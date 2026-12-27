"""P20 isolation, subscriber rotation, old leases and independent SQLite rollback."""
from contextlib import closing
import sqlite3

from p21_stream import routes, Stream, both, fails, Isolated, inspect, Raw
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, LostLease, Pending
from p18_guard import intercept
from bifrost_p20 import ProtectedQueue
from stack import wait


def copy(src, dst):
    with closing(sqlite3.connect(src)) as left, closing(sqlite3.connect(dst)) as right:
        left.backup(right)


def check(root, ports):
    p, a, b = routes(root, ports, queue_type=ProtectedQueue)
    stream = Stream.enroll(p, [a, b])
    x, y = (stream.subscribe(c) for c in (a, b))
    eid = publish(stream)
    assert eid.startswith(b"{bfq20:")
    with Raw(ports[0]) as raw:
        for key in (eid, stream.queue._operation_key(b"\0p21:roster"),
                    p.sites[0].key, a.sites[0].key, b.sites[0].key):
            assert raw("BR.DEL", key).startswith("-PROTECTED ")
    lease = x.claim(eid, 500)
    frame = intercept(a.sites[1], lambda: x.process(lease, **CREDIT))
    assert inspect(a).outcome == "pending"
    a.freeze()
    assert y.deliver(eid, 60000, **MAIL)
    fails(Isolated, lambda: stream.confirm(eid, [a, b], 60000))
    assert a.rotate(a.preview()["plan"]) == 2
    with Raw(ports[-1]) as raw:
        assert raw(*frame) == [0, []]
    fails(Isolated, lambda: x.audit(eid))
    x = stream.subscribe(a)
    fails(LostLease, lambda: x.resume(lease))
    assert x.audit(eid) == "pending" and score(a) is None
    key = x._projection(eid)[1]
    wait(lambda: x._flow.box.state(key).owner is None)
    current = x.claim(eid, 60000)
    fails(Pending, lambda: x.resume(current))
    assert x.retire(current, x.attempt(eid).nonce) is None
    x.process(current, **CREDIT)
    assert score(a) == b"10" and score(b) == b"25"
    assert stream.confirm(eid, [a, b], 60000)

    path = b.sites[1].inbox.path
    backup = root/"old"
    copy(path, backup)
    later = publish(stream, b"later")
    assert y.deliver(later, 60000, **MAIL)
    assert score(b) == b"50"
    copy(backup, path)
    fails(Isolated, lambda: stream.subscribe(b))
    assert x.deliver(later, 60000, **CREDIT)
    assert score(a) == b"20"
    fails(Isolated, lambda: stream.confirm(later, [a, b], 60000))
    assert not stream.queue.outbox.state(later).delivered
    print("P21 protected namespaces, subscriber rotation, stale frame and isolated SQLite rollback passed")


if __name__ == "__main__":
    both(check)
