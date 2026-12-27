"""One P17 delivery state cannot represent two independent subscribers."""
from pathlib import Path
from tempfile import TemporaryDirectory

from module import valkey
from p17_relay import make, pair, publish, Queue, OPTIONS, OperationConflict, fails
from bifrost_inbox import Inbox
from bifrost_relay import Worker


def check(root, port):
    q, a = pair(root, [port])
    b = Queue(a.client, b"other")
    left = make(q, a)
    right = Worker(q, Inbox(b), source=left.source, consumer=b"second")
    eid = publish(q)
    assert left.deliver(eid, 60000, **OPTIONS)
    assert right.inbox.lookup(right.key(eid)) is None
    assert right.box.state(eid).delivered
    assert not list(right.box.pending())
    fails(OperationConflict, lambda: right.deliver(eid, 60000, **OPTIONS))
    print("P17 correctly rejects a second binding, its shared ACK cannot track a second consumer")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p21-gap-") as tmp, valkey("backend=memory") as port:
        check(Path(tmp), port)
