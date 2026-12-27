"""Archive three P21 control histories without losing any subscriber's proof."""
from p21_stream import routes, Stream, both, Control, Raw, fails, Isolated
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, Pending
from bifrost_archive import ArchiveLedger, plan, apply
from bifrost_p20 import ProtectedQueue
from bifrost_transfer import checkpoint


def reopen(c):
    directory = c.log.path.parent/"segments"
    directory.mkdir(exist_ok=True)
    source, target = c.sites
    destination = target.inbox if hasattr(target, "inbox") else target.queue
    return Control(ArchiveLedger(c.log.path, directory), source.queue, destination,
                   source=c.source, consumer=c.consumer)


def cycle(c, generation, restore=False):
    c.freeze()
    before = c.log.path.parent/f"before{generation}"
    after = c.log.path.parent/f"after{generation}"
    trusted = checkpoint(c, before)
    apply(c, plan(c, keep=1)["approval"], keep=1)
    c = reopen(c)
    assert c.log.verify()["retained"] == 1
    if restore:
        apply(c, plan(c)["approval"])
        assert c.log.verify()["archived"] == 0
    assert checkpoint(c, after) == trusted and after.read_bytes() == before.read_bytes()
    assert c.rotate(c.preview()["plan"]) == generation
    return c


def check(root, ports):
    p, a, b = map(reopen, routes(root, ports, queue_type=ProtectedQueue))
    stream = Stream.enroll(p, [a, b])
    eid = publish(stream)
    assert stream.subscribe(a).deliver(eid, 60000, **CREDIT)
    p, a, b = [cycle(c, 2) for c in (p, a, b)]
    stream = Stream(p)
    assert stream.report(eid, [a, b]) == {a.consumer: "delivered", b.consumer: "unstarted"}
    fails(Pending, lambda: stream.confirm(eid, [a, b], 60000))
    assert not stream.subscribe(a).deliver(eid, 60000, **CREDIT)
    assert stream.subscribe(b).deliver(eid, 60000, **MAIL)
    assert score(a) == b"10" and score(b) == b"25"
    segment = next(a.log.directory.glob("*.bf22"))
    offline = segment.with_suffix(".offline")
    segment.rename(offline)
    before = p.current()
    fails(Isolated, lambda: stream.confirm(eid, [a, b], 60000))
    assert p.current() == before
    offline.rename(segment)
    assert stream.confirm(eid, [a, b], 60000)
    p, a, b = [cycle(c, 3, restore=True) for c in (p, a, b)]
    stream = Stream(p)
    assert stream.report(eid, [b, a]) == {a.consumer: "delivered", b.consumer: "delivered"}
    assert stream.audit(eid, [a, b]) == "delivered"
    assert stream.confirm(eid, [a, b], 60000)
    with Raw(ports[0]) as peer:
        for key in (eid, p.sites[0].key, a.sites[0].key, b.sites[0].key):
            assert peer("BR.DEL", key).startswith("-PROTECTED ")
    assert score(a) == b"10" and score(b) == b"25"
    print("P22 byte-identical C19 checkpoints, P20 protection and P21 independent proofs passed")


if __name__ == "__main__":
    both(check)
