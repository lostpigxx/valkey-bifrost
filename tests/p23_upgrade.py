"""Move a partially consumed P20/P21 event from archived SQLite controls to TiKV."""
from module import Client as Raw
from p16_model import Session
from p19_ledger import fixture
from p21_stream import routes, Stream, Control, fails, Isolated
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, LostLease, Pending
from p22_cross import reopen
from bifrost_archive import plan, apply
from bifrost_authority import Authority, probe
from bifrost_inbox import scan
from bifrost_p20 import ProtectedQueue
from bifrost_transfer import checkpoint, install
from stack import wait


def attach(root, peer, route, location=None):
    # Pin once on initial allocation. The second frontend must match that pin.
    client = Session(root/("authority-"+route.consumer.hex()), peer)
    name = b"p23-"+route.consumer
    log = Authority(client, name, location or probe(client, name))
    source, target = route.sites
    destination = target.inbox if hasattr(target, "inbox") else target.queue
    return Control(log, source.queue, destination, source=route.source, consumer=route.consumer)


def markers(controls):
    return [[site.read() for site in c.sites] for c in controls]


def upgrade(root, old, writer, reader):
    remote = [attach(root, writer, c) for c in old]
    approvals, images = [], []
    before = markers(old)
    for i, (c, new) in enumerate(zip(old, remote)):
        c.freeze()
        approvals.append(c.preview()["plan"])
        apply(c, plan(c, keep=1)["approval"], keep=1)
        assert c.log.verify()["retained"] == 1
        image = root/f"frozen{i}.c19"
        [segment] = c.log.directory.glob("*.bf22")
        offline = segment.with_suffix(".offline")
        segment.rename(offline)
        fails(Isolated, lambda: checkpoint(c, image))
        assert not image.exists()
        offline.rename(segment)
        trusted = checkpoint(c, image)
        images.append((image, trusted))
        fails(Isolated, lambda: install(new, image, "0"*64))
        assert not list(scan(new.log.client, new.log.prefix, 8))
        assert markers(old) == before

    # Stage all three before changing any marker. A valid snapshot from
    # another subscriber cannot substitute for this subscriber's evidence.
    fails(Isolated, lambda: install(remote[1], *images[2]))
    assert not list(scan(remote[1].log.client, remote[1].log.prefix, 8))
    for c, new, image in zip(old, remote, images):
        assert install(new, *image) == new.current()[1]
        assert list(new.log.history())[:-1] == list(c.log.history())
        assert new.current()[0]["mode"] == "frozen"
    assert markers(old) == before

    controls = [attach(root, reader, c, new.log.location.hex()) for c, new in zip(old, remote)]
    for i, (c, new, token) in enumerate(zip(old, controls, approvals)):
        fails(Isolated, lambda: new.rotate(token))
        assert new.rotate(new.preview()["plan"]) == 2
        fails(Isolated, c.preview)
        if i == 0:
            # An active producer cannot summarize still-frozen subscribers.
            stream = Stream(new)
            [event] = stream.pending()
            prior = new.current()
            fails(Isolated, lambda: stream.confirm(event, controls[1:], 60000))
            assert new.current() == prior and not stream.queue.outbox.state(event).delivered
    assert all(x.current() == y.current() for x, y in zip(controls, remote))
    print("P23 three missing segments, wrong digests, wrong member and partial activation rejected")
    return controls


def check(root, business, peer, writer, reader):
    old = list(map(reopen, routes(root, [business], queue_type=ProtectedQueue, peers=[peer])))
    stream = Stream.enroll(old[0], old[1:])
    x, y = [stream.subscribe(c) for c in old[1:]]
    event = publish(stream, b"old\x00\xff")
    receipt = x.deliver(event, 60000, **CREDIT)
    handle = y.claim(event, 8000)
    assert receipt and handle
    partial = {old[1].consumer: "delivered", old[2].consumer: "new"}
    assert stream.report(event, old[1:]) == partial
    assert (score(old[1]), score(old[2])) == (b"10", None)

    p, a, b = upgrade(root, old, writer, reader)
    current = Stream(p)
    credit, mail = [current.subscribe(c) for c in (a, b)]
    assert handle.grant.generation == 1 and mail._flow.generation == 2
    assert current.report(event, [b, a]) == partial
    before = [c.current() for c in (p, a, b)]
    fails(Isolated, lambda: y.process(handle, **MAIL))
    fails(Isolated, lambda: x.deliver(event, 60000, **CREDIT))
    fails(LostLease, lambda: mail.process(handle, **MAIL))
    fails(Pending, lambda: current.confirm(event, [a, b], 60000))
    assert credit.lookup(event) == receipt and not credit.deliver(event, 60000, **CREDIT)
    assert peer("BR.DEL", event).startswith("-PROTECTED ")
    assert [c.current() for c in (p, a, b)] == before
    assert (score(a), score(b)) == (b"10", None)

    wait(lambda: mail._flow.box.state(handle.grant.event_id).owner is None)
    assert mail.deliver(event, 60000, **MAIL)
    assert current.confirm(event, [a, b], 60000)
    assert (score(a), score(b)) == (b"10", b"25")
    later = publish(current, b"new\xff\x00")
    assert mail.deliver(later, 60000, **MAIL)
    assert credit.deliver(later, 60000, **CREDIT)
    assert current.confirm(later, [b, a], 60000)
    final = [c.current() for c in (p, a, b)]
    for eid in (event, later):
        assert current.audit(eid, [a, b]) == "delivered"
        assert current.confirm(eid, [a, b], 60000)
        assert not mail.deliver(eid, 60000, **MAIL)
        assert not credit.deliver(eid, 60000, **CREDIT)
    assert [c.current() for c in (p, a, b)] == final
    assert not list(current.pending()) and (score(a), score(b)) == (b"20", b"50")
    print("P23 archived P20/P21 migration to three controls on dedicated TiKV, old and new orders passed")


if __name__ == "__main__":
    with fixture() as (root, pd, ports, business), Raw(business) as peer, \
            Raw(ports[0]) as writer, Raw(ports[1]) as reader:
        check(root, business, peer, writer, reader)
