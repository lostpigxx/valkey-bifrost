"""Real stale command, expired authority, same-generation rollback, and both backends."""
from contextlib import closing
import sqlite3

from module import Client as Raw
from p16_history import capture
from p18_control import control, fixture, fails, Isolated
from p17_relay import publish, OPTIONS, values, LostLease, Check, ConditionFailed
from bifrost_guard import Relay
from bifrost_business import Event, SetValue


def score(c):
    t = c.sites[1]
    return t.inbox.value(b"score") if hasattr(t, "inbox") else values(t.queue, b"score")[0]


def intercept(site, call):
    from p16_history import Prepared
    client = site.queue.client
    send = client._request

    def capture_write(frame):
        if frame[0] in client._writes:
            raise Prepared(frame)
        return send(frame)
    client._request = capture_write
    try:
        return capture(call)
    finally:
        client._request = send


def check(root, ports):
    for ext in (False, True):
        c = control(root, ports, ext, str(ext))
        c.provision()
        w = Relay(c)
        q, box = w.queue, w.box
        # Completion costs six terms before the identity marker. Confirm
        # rejection before registering a proposal, then exercise the limit.
        job = b"at-limit"
        assert q.enqueue(job, job)
        lease = q.claim(job, 120000)
        changes = [SetValue(b"limit"+bytes([i]), b"ok") for i in range(2)]
        events = [Event(b"paid", job), Event(b"second", job)]
        before = c.current()
        fails(ValueError, lambda: q.complete(lease, operation_id=job, changes=changes, events=events))
        assert c.current() == before and q.lookup(job) is None
        receipt = q.complete(lease, operation_id=job, changes=changes[:1], events=events)
        assert q.audit(job) == (receipt, ("pending", "pending"))
        assert values(q, changes[0].name, changes[1].name) == [b"ok", None]
        a = publish(q)
        assert w.deliver(a, 60000, **OPTIONS) and score(c) == b"10"
        assert w.audit(a) == "delivered" and not w.deliver(a, 60000, **OPTIONS)
        b = publish(q, b"b")
        h = box.claim(b, 120000)
        assert q.enqueue(b"task", b"old")
        lease = q.claim(b"task", 120000)
        fails(Isolated, lambda: box.ack(h))
        fails(ValueError, lambda: w.process(h, changes=[SetValue(bytes([i]), b"") for i in range(10)]))
        assert w.audit(b) == "new"
        bad = [SetValue(b"x", b"written"), Check(b"last", b"required")]
        fails(ConditionFailed, lambda: w.process(h, changes=bad))
        assert w.audit(b) == "pending"
        assert w.retire(h, w.attempt(b).nonce) is None and w.audit(b) == "retired"
        c.freeze()
        assert c.rotate(c.preview()["plan"]) == 2
        fresh = Relay(c)
        fails(Isolated, lambda: w.lookup(a))
        fails(LostLease, lambda: fresh.box.nack(h))
        fails(LostLease, lambda: fresh.queue.ack(lease))
        assert fresh.audit(a) == "delivered"
        eid = publish(fresh.queue, b"new")
        if ext:
            target = c.sites[1]
            old = root/"before"
            with closing(target.inbox._connect()) as db, closing(sqlite3.connect(old)) as backup:
                db.backup(backup)
            assert fresh.deliver(eid, 60000, **OPTIONS) and score(c) == b"20"
            # Restore identical dataset ID, inode and generation, but older progress.
            with closing(sqlite3.connect(old)) as backup, closing(target.inbox._connect()) as db:
                backup.backup(db)
            fails(Isolated, lambda: fresh.lookup(eid))
            fails(Isolated, lambda: Relay(c))
            c.freeze()
            fails(Isolated, c.preview)
        else:
            # Stop the target after the SDK journal is committed. Send the exact old frame later.
            d = fresh.box.claim(eid, 120000)
            cmd = intercept(c.sites[1], lambda: fresh.process(d, **OPTIONS))
            assert int(cmd[1]) == 4
            c.freeze()
            assert c.rotate(c.preview()["plan"]) == 3
            with Raw(ports[-1]) as raw:
                assert raw(*cmd) == [0, []]
            assert Relay(c).audit(eid) == "pending" and score(c) == b"10"
            assert values(c.sites[1].queue, b"x") == [None]
            full = Relay(c)
            z = publish(full.queue, b"batch")
            assert full.deliver(z, 60000, changes=[SetValue(bytes([i]), b"ok") for i in range(9)])
            assert values(c.sites[1].queue, *[bytes([i]) for i in range(9)]) == [b"ok"]*9
        print("Guarded transfer, stale grants, rollback or delayed command passed", ext)


if __name__ == "__main__":
    fixture(check)
