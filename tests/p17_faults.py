"""Fifteen relay transitions at seven TiKV commit boundaries and real quorum loss."""
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from module import Client as Raw, valkey
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import run, interrupt
from p14_client import Unresolved
from p16_history import Session, Capture, capture
from p16_faults import Expect
from p17_relay import Queue, make, publish, slot, OPTIONS, Adjust, Check, fails
from bifrost_business import Event, SetValue
from regions import split, local_api
from restore import ctl
from stack import tikv, wait

CASES = ("publish", "claim", "renew", "release", "reserve", "bound", "credit", "batch",
         "conflict", "block", "permit", "retry", "retry_credit", "ack", "stale")
JOB = b"order"
LIMIT = 900000


def prepare(root, raw, name, kind):
    def queue(tag, cls=Session):
        return Queue(cls(root/"db", raw), tag+name)

    s, t = queue(b"s"), queue(b"t")
    plan_s, plan_t = queue(b"s", Capture), queue(b"t", Capture)
    box, cap = s.outbox, plan_s.outbox
    w, send, take = make(s, t), make(plan_s, t), make(s, plan_t)
    eid = box.event_id(JOB, 0)
    score = t.business_key(b"score")
    assert raw("BR.SET", score, 0, "PX", LIMIT) == "OK"
    if kind == "bound":
        assert w.deliver(publish(s, b"earlier"), LIMIT)
    if kind == "publish":
        assert s.enqueue(JOB, b"work")
        lease = s.claim(JOB, LIMIT)
        cmd = capture(lambda: plan_s.complete(lease, operation_id=JOB, changes=[Adjust(b"orders", 1)],
                                               events=[Event(b"paid", JOB)]))
    else:
        assert publish(s, JOB) == eid
        if kind == "claim":
            cmd = capture(lambda: cap.claim(eid, LIMIT))
        else:
            h = box.claim(eid, LIMIT)
            if kind == "renew":
                cmd = capture(lambda: cap.renew(h, LIMIT))
            elif kind == "release":
                cmd = capture(lambda: cap.nack(h))
            elif kind in ("bound", "reserve"):
                cmd = capture(lambda: send.process(h, **OPTIONS))
            else:
                opts = OPTIONS
                if kind == "batch":
                    opts = dict(changes=[Adjust(b"score", 10), Check(b"guard", None)]
                                +[SetValue(bytes([i]), b"\0\xff", None) for i in range(8)])
                cmd = capture(lambda: take.process(h, **opts))
                a = w.attempt(eid)
                if kind == "conflict":
                    assert raw("BR.SET", score, 0, "KEEPTTL") == "OK"
                elif kind == "block":
                    cmd = capture(lambda: take.inbox.retire(a.intent, a.nonce))
                elif kind == "permit":
                    cmd = capture(lambda: send.retire(h, a.nonce))
                elif kind in ("retry", "retry_credit"):
                    assert w.retire(h, a.nonce) is None
                    worker = send if kind == "retry" else take
                    cmd = capture(lambda: worker.process(h, **opts))
                elif kind in ("ack", "stale"):
                    assert w.inbox.consume(a.intent, a.nonce) == a.intent
                    cmd = capture(lambda: send.resume(h))
                    if kind == "stale":
                        box.renew(h, LIMIT)
                else:
                    assert kind in ("credit", "batch")
    assert cmd[0] == b"BR.APPLYV" and cmd[-2] == b"ID"
    names = raw("COMMAND", "GETKEYS", *cmd)
    assert len(names) == int(cmd[1])
    before = raw("BR.MGETV", *names)
    for _ in range(2):
        for k, row in zip(names, before):
            assert raw("BR.GET", k) == row[0]
        assert raw("BR.GET", score) in (b"0", b"10")
    ok = kind not in ("conflict", "stale")
    return w, eid, cmd, Expect(len(names), ok), names, before, w.audit(eid)


def applied_values(cmd, names, before):
    values = []
    i = 2
    for key, (old, version) in zip(names, before, strict=True):
        assert cmd[i:i+2] == (key, version)
        action = cmd[i+2]
        i += 3
        if action == b"CHECK":
            values.append(old)
        elif action == b"DEL":
            values.append(None)
        else:
            assert action in (b"SET", b"PX", b"KEEP")
            i += int(action == b"PX")
            values.append(cmd[i])
            i += 1
    assert cmd[i] == b"ID"
    return values


def verify(pd, warm, fresh, kind, data, committed):
    w, eid, cmd, expectation, keys, before, initial = data
    changed = committed and expectation.success
    status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    after = fresh("BR.MGETV", *keys)
    assert warm("BR.MGETV", *keys) == after
    for key, row in zip(keys, after):
        assert warm("BR.GET", key) == row[0]
    client = w.queue.client
    if committed:
        assert status[0] == b"COMMITTED" and expectation == status[1]
        result = client.resolve(cmd[-1])
        assert [int(result.applied), list(result.versions)] == status[1]
    else:
        assert status == [b"MISSING", None]
        assert fails(Unresolved, lambda: client.resolve(cmd[-1])).reason == "MISSING"
    if changed:
        assert [r[0] for r in after] == applied_values(cmd, keys, before)
        assert [r[1] for r in after] == status[1][1]
    else:
        assert after == before
    expected = {"publish": "new", "reserve": "pending", "bound": "pending",
                "credit": "confirmable", "batch": "confirmable", "permit": "retired",
                "retry": "pending", "retry_credit": "confirmable", "ack": "delivered"}
    phase = w.audit(eid)
    assert phase == (expected.get(kind, initial) if changed else initial), (kind, changed, phase, initial)
    target = w.inbox.queue
    score = target.business_key(b"score")
    assert warm("BR.GET", score) == fresh("BR.GET", score) == (
        b"10" if phase in ("delivered", "confirmable") else b"0")
    assert 0 < fresh("BR.PTTL", score) <= LIMIT
    if kind == "block":
        a = w.attempt(eid)
        assert w.inbox.retired(a.intent, a.nonce) == bool(changed)
    for q in (w.queue, target):
        assert "checked records=" in ctl(pd, slot(q), "check", 1, 1)
    probe = target.business_key(b"unrelated")
    before_probe = fresh.stats()
    reply = fresh("BR.SET", probe, b"ok")
    observed = warm("BR.GET", probe)
    after_probe = fresh.stats()
    delta = {k: n-before_probe[k] for k, n in after_probe.items()
             if k in before_probe and n != before_probe[k] and "_le_" not in k}
    assert (reply, observed) == ("OK", b"ok"), (kind, probe, reply, observed, delta)


def matrix(root, pd, warm, fresh):
    slots, delayed = set(), []
    for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i == 1:
            boundary = split(pd)
            api = local_api(pd)
            cut = "0800000000000000F8"
            api("regions/split", {"split_keys": [cut]})

            def divided():
                return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
            wait(divided)
        for j, kind in enumerate(CASES):
            name = f"{i}-{j}".encode()
            while True:
                tags = {slot(Queue(None, prefix+name)) for prefix in (b"s", b"t")}
                if len(tags) == 2 and not tags & slots:
                    break
                name += b"x"
            slots.update(tags)
            data = prepare(root, warm, name, kind)
            print("inject", point, kind)
            inject(pd, point, data[2], data[3])
            if point in BEFORE:
                delayed.append((point, kind, data))
                deadline = time.monotonic()+21
            else:
                verify(pd, warm, fresh, kind, data, True)
                print(point, kind, "passed")
    # Keep all three cohorts together. A Region scan alone can leave a
    # pessimistic secondary blocking a new writer after its primary expires.
    time.sleep(max(0, deadline-time.monotonic()))
    for point, kind, data in delayed:
        verify(pd, warm, fresh, kind, data, False)
        print(point, kind, "passed")
    assert len(slots) == 210 and boundary() and divided()
    print("105 relay commit boundaries passed")


def quorum(pd, api, nodes, warm, majority, root):
    kind = "credit" if majority else "ack"
    data = prepare(root, warm, kind.encode(), kind)
    worker, eid, cmd, expected = data[:4]
    read = ("BR.GET", worker.inbox.queue.business_key(b"score") if majority else eid)
    leader, reply = interrupt(pd, api, nodes, warm, majority, cmd, read, expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
        fresh.conn.settimeout(25)
        status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
        committed = status[0] == b"COMMITTED"
        assert committed or reply != expected
        verify(pd, warm, fresh, kind, data, committed)
        print("Quorum", kind, leader, status[0], worker.audit(eid), "passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p17-faults-") as folder:
        with tikv() as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as a, \
                valkey(f"pd_endpoints={pd}") as b, Raw(a) as warm, Raw(b) as fresh:
            matrix(Path(folder), pd, warm, fresh)
        run(Path(folder), scenario=quorum)
