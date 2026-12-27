"""Exercise P18 control and the P20 namespace, including lost replies and rotations."""
from module import Client as Raw
from p18_control import Control, ROUTE, fixture, fails, Isolated, SQLiteInbox
from p18_guard import Relay, score, publish, OPTIONS, intercept
from p18_resolve import answer, lost, inspect, resolve, Unresolved
from p20_commands import reject
from bifrost import Client, ServerError
from bifrost_evidence import Evidence
from bifrost_p20 import ProtectedQueue
from bifrost_queue import Queue


def flow(root, ports, tag=b"", external=False):
    src = ProtectedQueue(Client(root/"source", port=ports[0]), b"\x00\xffsrc"+tag)
    target = SQLiteInbox(root/"external", b"dest"+tag) if external else ProtectedQueue(
        Client(root/"target", port=ports[-1]), b"dest"+tag)
    return Control(root/("ledger"+tag.hex()), src, target, **ROUTE)


def enrollment(root, ports):
    # A mistaken downgrade must fail even before either marker exists.
    c = flow(root, ports, b"interrupted")
    a, b = [s.queue for s in c.sites]
    legacy = Queue(a.client, a.name)
    assert legacy.prefix != a.prefix
    assert legacy.client.read("BR.GETV", legacy.prefix+b"dataset18")[0] is None
    c.resume = lambda _: (_ for _ in ()).throw(InterruptedError())
    fails(InterruptedError, c.provision)
    fails(Isolated, lambda: Control(c.log.path, legacy, b, **ROUTE))
    c = flow(root, ports, b"interrupted")
    assert c.resume(c.current()[0]["plan"]) == 1
    assert legacy.client.read("BR.GETV", legacy.prefix+b"dataset18")[0] is None

    class WrongPolicy:
        def _request(self, args):
            return [0, b""]

    fails(Isolated, lambda: ProtectedQueue(WrongPolicy(), b"x"))
    print("Enrollment downgrade, unsupported protection and aliasing rejected")


def check(root, ports):
    enrollment(root, ports)
    for external in (False, True):
        tag = bytes([external])
        c = flow(root, ports, tag, external)
        c.provision()
        w = Relay(c)
        q = w.queue
        assert q.prefix == c.sites[0].queue.prefix
        fails(ServerError, lambda: c.sites[0].queue.enqueue(b"raw", b"order"))
        a = publish(q)
        assert not external or w.deliver(a, 60000, **OPTIONS)
        if not external:
            h = w.box.claim(a, 60000)
            with answer(c.sites[1].queue.client, lost):
                fails(Unresolved, lambda: w.process(h, **OPTIONS))
            report = inspect(c)
            assert report.outcome == "committed"
            resolve(c, report)
            assert w.resume(h).result == b"yes"
        assert w.audit(a) == "delivered" and score(c) == b"10"
        marker = c.sites[0].key
        with Raw(ports[0]) as peer:
            reject(peer, ("BR.DEL", marker))
            reject(peer, ("BR.SET", q.business_key(b"orders"), b"999"))
        late = intercept(c.sites[0], lambda: q.enqueue(b"late", b"order"))
        c.freeze()
        assert c.rotate(c.preview()["plan"]) == 2
        with Raw(ports[0]) as peer:
            assert peer(*late) == [0, []]
        fails(Isolated, lambda: w.queue.enqueue(b"bad", b"stale"))
        reopened = flow(root, ports, tag, external)
        fresh = Relay(reopened)
        assert fresh.queue.state(b"late").payload is None
        assert Evidence(reopened).require_consistent() == {a: "delivered"}
        b = publish(fresh.queue, b"b")
        assert fresh.deliver(b, 60000, **OPTIONS)
        assert score(c) == b"20"
        print("Protected SDK, raw queue refusal, generation fence and two credits passed", external)


if __name__ == "__main__":
    fixture(check)
