"""Recover obligations across a P21 upgrade, two roster changes and physical replacement."""
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from module import Client as Raw, valkey
from p16_model import Session
from p21_stream import PEOPLE, routes, Stream, Isolated, fails
from p21_publish import publish, Adjust
from p21_independent import CREDIT, MAIL, score, LostLease, Pending
from p21_migration import copy
from p22_cross import reopen
from p23_upgrade import attach, markers
from bifrost_archive import plan, apply
from bifrost_authority import probe
from bifrost_dynamic import Dynamic
from bifrost_guard import LocalInbox
from bifrost_inbox import scan
from bifrost_p20 import ProtectedQueue
from bifrost_recovery import inspect, resolve
from bifrost_transfer import checkpoint, install
from regions import split, assert_boundary
from restore import ctl
from stack import tikv, wait

MEMBERS = (*PEOPLE, b"audit\0\xff")
AUDIT = dict(changes=(Adjust(b"score", 40),), result=b"audit")
LEASE = 120000


@dataclass(frozen=True)
class Image:
    business: Path
    sqlite: Path
    checkpoints: list
    approvals: list


@contextmanager
def cluster(archive=None):
    with tikv() as pd:
        split(pd)
        if archive is not None:
            ctl("import", pd, archive)
            ctl("verify", pd, archive)
        with valkey(f"pd_endpoints={pd}", "cache_entries=64") as port, Raw(port) as peer:
            yield pd, peer
        assert_boundary(pd)


def queues(folder, data, sqlite=None):
    folder.mkdir()
    result = routes(folder, [], consumers=MEMBERS, provision=sqlite is None,
                    peers=[data], queue_type=ProtectedQueue)
    if sqlite is not None:
        copy(sqlite, result[2].sites[1].inbox.path)
    return result


def snapshot(folder, pd, controls, archive=False):
    folder.mkdir()
    checkpoints, approvals = [], []
    for i, c in enumerate(controls):
        c.freeze()
        if archive:
            apply(c, plan(c, keep=1)["approval"], keep=1)
            assert c.log.verify()["retained"] == 1
        file = folder/f"control-{i}.c19"
        checkpoints.append((file, checkpoint(c, file)))
        approvals.append(c.preview()["plan"])
    business, sqlite = folder/"business.v9", folder/"consumer.sqlite"
    copy(controls[2].sites[1].inbox.path, sqlite)
    ctl("export", pd, business)
    assert business.read_bytes()[:8] == b"BFRST009"
    ctl("verify", pd, business)
    return Image(business, sqlite, checkpoints, approvals)


def load(controls, image):
    original = markers(controls)
    for c, (path, trusted) in zip(controls, image.checkpoints, strict=True):
        assert install(c, path, trusted) == c.current()[1]
        assert c.current()[0]["mode"] == "frozen"
    assert markers(controls) == original


def activate(controls, image):
    # Inspect every physical site and reconcile evidence before the first CAS.
    plans = [c.preview()["plan"] for c in controls]
    before = markers(controls)
    for c, prior in zip(controls, image.approvals, strict=True):
        fails(Isolated, lambda: c.rotate(prior))
    assert markers(controls) == before
    for c, token in zip(controls, plans, strict=True):
        next_generation = c.current()[0]["generation"]+1
        assert c.rotate(token) == next_generation
    # A stale installer may reconnect after another operator activated the sites.
    active = [c.current() for c in controls]
    for c, args in zip(controls, image.checkpoints, strict=True):
        fails(Isolated, lambda: install(c, *args))
    assert active == [c.current() for c in controls]


def legacy(root, pd, data, authority):
    local = list(map(reopen, queues(root/"legacy", data)))
    producer, a, b, _ = local
    old = Stream.enroll(producer, [a, b])
    done = publish(old, b"closed\x00")
    assert old.subscribe(a).deliver(done, LEASE, **CREDIT)
    assert old.subscribe(b).deliver(done, LEASE, **MAIL)
    assert old.confirm(done, [a, b], LEASE)
    open_event = publish(old, b"open\xff")
    assert old.subscribe(b).deliver(open_event, LEASE, **MAIL)
    assert old.report(open_event, [a, b]) == {a.consumer: "unstarted", b.consumer: "delivered"}
    assert (score(a), score(b)) == (b"10", b"50")
    first = snapshot(root/"p21", pd, local, archive=True)

    # Move each local P22 log to an independent TiKV deployment before upgrading.
    pin = probe(Session(root/"pin", authority), b"allocation")
    remote = [attach(root, authority, c, pin) for c in local]
    load(remote, first)
    activate(remote, first)
    fails(Isolated, lambda: old.confirm(open_event, [a, b], LEASE))
    for c in local:
        fails(Isolated, c.preview)
    print("P24 four archived logs migrated, P21 complete and partial events preserved")
    return remote, first, pin, done, open_event


def balances(controls):
    return tuple(score(c) for c in controls[1:])


def orders(stream):
    queue = stream.queue
    return queue.client.read("BR.GETV", queue.business_key(b"orders"))[0]


def changed(controls, done, opened):
    producer, a, b, c = controls
    stream = Dynamic.upgrade(producer, [a, b])
    assert stream.version == stream.version_of(done) == stream.version_of(opened) == 1
    assert orders(stream) == b"2"
    assert stream.audit(done, [a, b]) == "delivered"
    assert stream.report(opened, [a, b]) == {a.consumer: "unstarted", b.consumer: "delivered"}
    stream = stream.add(c)
    middle = publish(stream, b"middle\x00\xff")
    assert stream.version == stream.version_of(middle) == 2
    assert stream.subscribe(a).deliver(middle, LEASE, **CREDIT)
    stream = stream.remove(a)
    assert stream.status(a) == "draining"
    fails(Pending, lambda: stream.exit(a))

    latest = publish(stream, b"latest\xff\x00")
    assert stream.version == stream.version_of(latest) == 3
    mail = stream.subscribe(b)
    handle = mail.claim(latest, 15000)
    assert handle

    # Interrupt after the SQLite commit but before control settlement.
    with patch.object(LocalInbox, "finish", side_effect=InterruptedError):
        fails(InterruptedError, lambda: mail.process(handle, **MAIL))
    status = inspect(b)
    assert status.outcome == "committed" and status.index == 1
    resolve(b, status)
    assert inspect(b).outcome == "clear"
    assert stream.report(latest, [c, b]) == {b.consumer: "confirmable", c.consumer: "unstarted"}
    assert balances(controls) == (b"20", b"75", None)
    assert orders(stream) == b"4"
    print("P24 draining member, V1/V2 obligations and V3 SQLite confirmation pending")
    return middle, latest, handle


def restored(root, data, authority, pin, sqlite):
    return [attach(root, authority, c, pin) for c in queues(root, data, sqlite)]


def reject_stale(root, pd, data, authority, pin, previous, early, latest):
    folder = root/"old-business"
    old = queues(folder, data, latest.sqlite)
    fails(Isolated, lambda: attach(folder, authority, old[0], previous))
    controls = [attach(folder, authority, c, pin) for c in old]
    for c, (past, _), (_, trusted) in zip(controls, early.checkpoints, latest.checkpoints, strict=True):
        fails(Isolated, lambda: install(c, past, trusted))
        assert not list(scan(c.log.client, c.log.prefix, 8))

    # Fresh C19 evidence does not authorize older but valid P21 business data.
    load(controls, latest)
    before = [c.current() for c in controls]
    for c in controls:
        fails(Isolated, c.preview)
    fails(Isolated, lambda: Dynamic(controls[0]))
    assert before == [c.current() for c in controls]
    assert balances(controls) == (b"10", b"75", None)
    ctl("verify", pd, early.business)
    print("P24 old control location, four stale checkpoints and stale V9 business archive isolated")


def finish(controls, events, handle):
    producer, a, b, c = controls
    done, opened, middle, latest = events
    s = Dynamic(producer)
    assert s.version == 3 and s.status(a) == "draining"
    expected = {done: (1, [a, b]), opened: (1, [a, b]), middle: (2, [a, b, c]), latest: (3, [b, c])}
    for eid, (version, members) in expected.items():
        assert s.version_of(eid) == version
        assert s.roster(eid) == tuple(sorted(m.consumer for m in members))
    assert s.audit(done, [b, a]) == "delivered"
    assert s.report(opened, [a, b]) == {a.consumer: "unstarted", b.consumer: "delivered"}
    assert s.report(middle, [a, b, c]) == {
        a.consumer: "delivered", b.consumer: "unstarted", c.consumer: "unstarted"}
    assert s.report(latest, [b, c]) == {b.consumer: "confirmable", c.consumer: "unstarted"}

    credit, mail, audit = [s.subscribe(m) for m in (a, b, c)]
    before = [m.current() for m in controls]
    fails(Isolated, lambda: s.confirm(opened, [b, c], LEASE))
    fails(Isolated, lambda: s.confirm(middle, [b, c], LEASE))
    fails(Pending, lambda: s.exit(a))
    assert handle.grant.generation + 1 == b.current()[0]["generation"]
    fails(LostLease, lambda: mail.resume(handle))
    assert [m.current() for m in controls] == before
    assert balances(controls) == (b"20", b"75", None) and orders(s) == b"4"

    # Confirm the committed SQLite transaction without another consume.
    wait(lambda: mail._flow.box.state(handle.grant.event_id).owner is None)
    target = b.sites[1].read()
    with patch.object(LocalInbox, "consume", side_effect=AssertionError("replayed SQLite write")):
        assert mail.resume(mail.claim(latest, LEASE))
    assert b.sites[1].read() == target and score(b) == b"75"
    assert audit.deliver(latest, LEASE, **AUDIT)
    assert s.confirm(latest, [b, c], LEASE)
    assert credit.deliver(opened, LEASE, **CREDIT)
    assert s.confirm(opened, [b, a], LEASE)
    assert mail.deliver(middle, LEASE, **MAIL)
    assert audit.deliver(middle, LEASE, **AUDIT)
    assert s.confirm(middle, [c, b, a], LEASE)
    assert s.exit(a)

    s = Dynamic(producer)
    assert s.status(a) == "exited" and s.version == 3
    after = publish(s, b"after-recovery")
    assert s.version_of(after) == 3 and s.roster(after) == s.roster(latest)
    assert s.subscribe(b).deliver(after, LEASE, **MAIL)
    assert s.subscribe(c).deliver(after, LEASE, **AUDIT)
    assert s.confirm(after, [b, c], LEASE)
    expected[after] = (3, [b, c])
    terminal = [m.current() for m in controls]
    for eid, (_, members) in expected.items():
        assert s.audit(eid, members) == "delivered"
        assert s.confirm(eid, members, LEASE)
        assert not s.subscribe(b).deliver(eid, LEASE, **MAIL)
    assert [m.current() for m in controls] == terminal
    assert not list(s.pending()) and balances(controls) == (b"30", b"125", b"120")
    assert orders(s) == b"5" and all(inspect(m).outcome == "clear" for m in controls)
    print("P24 five confirmed orders under three original rosters, balances 30/125/120 passed")


def check(root):
    with cluster() as (pd, data), cluster() as (_, authority):
        controls, early, old_pin, done, opened = legacy(root, pd, data, authority)
        middle, last, handle = changed(controls, done, opened)
        latest = snapshot(root/"p24", pd, controls)
    # Both original clusters and all of their serving processes are gone.
    with cluster() as (_, authority):
        pin = probe(Session(root/"recovery-pin", authority), b"allocation")
        assert old_pin != pin
        with cluster(early.business) as (pd, data):
            reject_stale(root, pd, data, authority, pin, old_pin, early, latest)
        with cluster(latest.business) as (pd, data):
            old = restored(root/"old-sqlite", data, authority, pin, early.sqlite)
            before = [c.current() for c in old]
            fails(Isolated, old[2].preview)
            assert before == [c.current() for c in old]
            assert balances(old) == (b"20", b"50", None)
            ctl("verify", pd, latest.business)
            controls = restored(root/"fresh", data, authority, pin, latest.sqlite)
            assert before == [c.current() for c in controls]
            activate(controls, latest)
            fails(Isolated, old[2].check)
            assert data("BR.DEL", opened).startswith("-PROTECTED ")
            print("P24 stale SQLite isolated, matching V9 and SQLite restored on new storage")
            finish(controls, (done, opened, middle, last), handle)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p24-restore-") as tmp:
        check(Path(tmp))
