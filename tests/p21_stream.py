"""Subscription registration, interruption, permanent bindings and publisher checks."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from module import valkey, Client as Raw
from p14_client import Client, fails
from p16_model import Session
from p17_relay import Queue
from p18_control import Control, SQLiteInbox
from p18_guard import Relay
from p18_resolve import inspect, resolve, Unresolved, answer, lost
from bifrost_subscriptions import Stream, Isolated
from stack import tikv
from regions import split, assert_boundary

PEOPLE = (b"credit\0", b"notify\xff")


def routes(root, ports, *, tag=b"", consumers=PEOPLE, external=True, provision=True, peers=None,
           queue_type=Queue):
    def create(who, i):
        folder = root/(tag+who).hex()
        folder.mkdir(exist_ok=True)

        def connection(label, j):
            return (Session(folder/label, peers[j]) if peers else Client(folder/label, port=ports[j]))

        src = queue_type(connection("src", 0), b"s"+tag+str(i).encode())
        target = b"t"+tag+str(i).encode()
        dst = (SQLiteInbox(folder/"target", target) if external and i == 2 else
               queue_type(connection("dst", -1), target))
        c = Control(folder/"control", src, dst, source=b"store", consumer=who)
        if provision:
            c.provision()
        return c
    return [create(who, i) for i, who in enumerate((b"all", *consumers))]


def fixture(call, *, memory=True):
    with ExitStack() as stack:
        tmp = Path(stack.enter_context(TemporaryDirectory(prefix="p21-")))
        if memory:
            ports = [stack.enter_context(valkey("backend=memory"))]
        else:
            pd = stack.enter_context(tikv())
            split(pd)
            ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", f"cache_entries={i}"))
                     for i in (0, 64)]
        call(tmp, ports)
        if not memory:
            assert_boundary(pd)


def both(call):
    import sys
    fixture(call)
    if "--memory" not in sys.argv:
        fixture(call, memory=False)


def check(root, ports):
    p, a, b = routes(root, ports)
    fails(Isolated, lambda: Stream(p))
    fails(ValueError, lambda: Stream.enroll(p, []))
    fails(ValueError, lambda: Stream.enroll(p, [a, a]))
    fails(ValueError, lambda: Stream.enroll(p, [a, p]))
    # First subscriber committed but its response was lost. No partial plan is usable.
    with answer(a.sites[0].queue.client, lost):
        ticket = fails(Unresolved, lambda: Stream.enroll(p, [b, a])).ticket
    fails(Isolated, lambda: Stream(p))
    assert inspect(a).outcome == "committed"
    resolve(a, inspect(a))
    assert a.sites[0].queue.client.resolve(ticket.id).applied
    fails(Isolated, lambda: Stream.enroll(p, [b]))
    stream = Stream.enroll(p, [a, b])
    assert stream.consumers == PEOPLE
    saved = [c.current() for c in (p, a, b)]
    assert Stream.enroll(p, [b, a]).consumers == PEOPLE
    assert saved == [c.current() for c in (p, a, b)]
    other, a2, b2 = routes(root, ports, tag=b"new")
    fails(Isolated, lambda: stream._open(a2))
    fails(Isolated, lambda: Stream.enroll(p, [a2, b]))
    fails(Isolated, lambda: Stream.enroll(other, [a, b2]))
    assert Relay(b2).queue.enqueue(b"occupied", b"payload")
    fails(Isolated, lambda: Stream.enroll(other, [b2]))
    assert not list(Relay(other).queue.ids())
    print("P21 interrupted enrollment, immutable roster, duplicate and foreign datasets passed")


if __name__ == "__main__":
    both(check)
