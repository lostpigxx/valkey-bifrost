"""Negative control. An external update alone does not survive the pre-ACK gap safely."""
from module import Client as Raw
from p16_business import fixture
from p14_client import Client
from p15_queue import Queue
from bifrost_business import Event
from stack import wait


def check(folder, ports):
    source = Queue(Client(folder/"producer", port=ports[0]), b"orders")
    target = Queue(Client(folder/"consumer", port=ports[-1]), b"points")
    assert source.enqueue(b"a", b"job")
    source.complete(source.claim(b"a", 30000), operation_id=b"a", events=[Event(b"paid", b"a")])
    box = source.outbox
    eid = box.event_id(b"a", 0)
    key = target.business_key(b"sum")
    first = box.claim(eid, 500)
    with Raw(ports[-1]) as c:
        assert c("BR.INCRBY", key, 10) == 10
        # Simulate a worker disappearing after target success, before source ACK.
        wait(lambda: box.state(eid).owner is None)
        second = box.claim(eid, 30000)
        assert first.event_id == second.event_id and first.owner != second.owner
        assert c("BR.INCRBY", key, 10) == 20
        assert box.ack(second).applied
        assert c("BR.GET", key) == b"20"
    print("Negative control reproduced two credits for one delivery ID")


if __name__ == "__main__":
    fixture(check)
