"""Crash a P24 author after journaling or after the reply, before local settlement."""
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from gate import crash
from module import Client as Raw, valkey
from p16_faults import Expect
from p17_faults import applied_values
from p18_resolve import Unresolved, answer, inspect, resolve
from p21_stream import routes, Stream, Isolated, fails
from p21_independent import CREDIT, MAIL, score, Pending
from p21_publish import Event, publish
from bifrost_control import marker
from bifrost_dataset import InFlight
from bifrost_dynamic import Dynamic
from bifrost_evidence import Evidence
from bifrost_p20 import ProtectedQueue
from regions import split, assert_boundary
from stack import tikv, wait


WIDTH = dict(activate=9, join=7, add=8, publish=12, remove=8, exit=8, summary=3, final=6)
OLD, JOB = b"old\0\xff", b"both\xff\0"
EVENTS = (Event(b"money", b"paid\0"), Event(b"mail", b"\xff"))
LEASE = 900000


def open_flows(root, raw, tag, *, provision):
    return routes(root, [], peers=[raw], tag=tag, external=False, provision=provision,
                  queue_type=ProtectedQueue)


def actor(flows, stage):
    p, _, b = flows
    return (b if stage == "join" else p), int(stage == "summary")


def issue(flows, stage, stop):
    """Pause exactly one real frame, with the local ticket and control intent durable."""
    p, a, b = flows
    if stage == "activate":
        s = Stream.enroll(p, [a, b])
        eid = publish(s, OLD)
        assert s.subscribe(b).deliver(eid, LEASE, **MAIL)
        action = lambda: Dynamic.upgrade(p, [a, b])
    elif stage in ("join", "add", "publish"):
        s = Dynamic.enroll(p, [a])
        publish(s, OLD)
        if stage == "publish":
            s = s.add(b)
            assert s.queue.enqueue(JOB, b"paid")
            h = s.queue.claim(JOB, LEASE)
            action = lambda: s.complete(h, operation_id=JOB, events=EVENTS, result=b"ok")
        else:
            action = lambda: s.add(b)
    else:
        s = Dynamic.enroll(p, [a, b])
        eid = publish(s, OLD)
        assert s.subscribe(b).deliver(eid, LEASE, **MAIL)
        if stage == "remove":
            action = lambda: s.remove(a)
        else:
            s = s.remove(a)
            assert s.subscribe(a).deliver(eid, LEASE, **CREDIT)
            if stage == "exit":
                action = lambda: s.exit(a)
            else:
                assert stage in ("summary", "final") and s.exit(a)
                action = lambda: s.confirm(eid, [a, b], LEASE)

    def intercept(send, frame):
        if frame[0] != b"BR.APPLYV":
            return send(frame)
        if stage == "final" and not (b":relay:" in frame[2] and frame[5][:1] == b"D"):
            return send(frame)
        return stop(send, frame)

    control, index = actor(flows, stage)
    with answer(control.sites[index].queue.client, intercept):
        action()
    raise AssertionError(("missed P24 frame", stage))


@contextmanager
def diagnose(raw, point, stage):
    """Keep the original exception. Diagnostics may only read, never retry a write."""
    try:
        yield
    except Exception as exc:
        print("P24 failed", point, stage, type(exc).__name__, flush=True)
        try:
            if isinstance(exc, Unresolved):
                t = exc.ticket
                print("P24 unresolved", point, stage, t.id, t.label, exc.reason, flush=True)
                status = raw("BR.RESULT", t.key, t.id, "WITHSTATUS")
                print("P24 read-only result", t.id, status[0], flush=True)
            keys = ("lock_conflicts", "lock_deadlocks", "lock_exhausted", "lock_retries",
                    "rollback_failed", "commit_unconfirmed", "read_lock_resolves")
            stats = raw.stats()
            print("P24 observer totals", {k: stats["bifrost_"+k] for k in keys}, flush=True)
        except Exception as diagnostic:
            print("P24 diagnostic failed", diagnostic, flush=True)
        raise


def check_frame(stage, prefix, cmd, keys, flows):
    assert cmd[0] == b"BR.APPLYV" and cmd[-2] == b"ID"
    assert len(set(keys)) == len(keys) == int(cmd[1]) == WIDTH[stage]
    assert all(key.startswith(prefix) for key in keys)
    assert keys[-1] == prefix+b"dataset18"
    head = prefix+b"head24"
    if stage in ("activate", "join", "add", "remove", "exit"):
        assert keys[0].startswith(prefix+b"done:") and cmd[4] == b"SET"
        op = bytes.fromhex(keys[0].split(b":")[-1].decode())
        assert keys[5] == prefix+b"op:"+op.hex().encode()
        if stage == "join":
            assert op == b"\0p21:roster"
            return
        assert keys[6] == head
        if stage == "exit":
            stamp = flows[1].current()[0]["sides"][0]["stamp"]
            assert op == b"\0p24:exit:"+marker(stamp).dataset
        else:
            version = 1 if stage == "activate" else 2
            assert op == b"\0p24:v:"+version.to_bytes(8, "big")
    elif stage == "publish":
        assert cmd[4] == b"DEL" and head in keys
        assert prefix+b"op:"+JOB.hex().encode() in keys
        assert sum(k.startswith(prefix+b"event:") for k in keys) == 2
    elif stage == "summary":
        assert keys[0].startswith(prefix+b"inbox:")
        return
    else:
        assert stage == "final" and keys[0].startswith(prefix+b"relay:") and cmd[5][:1] == b"D"
        return
    assert cmd[cmd.index(head)+2] == (b"CHECK" if stage in ("exit", "publish") else b"SET")


@dataclass
class Case:
    point: str
    stage: str
    flows: list
    cmd: tuple
    keys: list
    before: list
    expected: Expect


def snapshot(point, stage, flows, raw, cmd):
    control, index = actor(flows, stage)
    q = control.sites[index].queue
    print("P24 prepared", point, stage, cmd[-1].decode(), flush=True)
    keys = raw("COMMAND", "GETKEYS", *cmd)
    check_frame(stage, q.prefix, cmd, keys, flows)
    pending = control.current()[0]["sides"][index]["pending"]
    assert pending["request"] == cmd[-1].hex()
    assert pending["keys"] == [k.hex() for k in keys]
    ticket, = q.client.pending()
    assert (ticket.id, ticket.key) == (cmd[-1], keys[0])
    assert raw("BR.RESULT", ticket.key, ticket.id, "WITHSTATUS") == [b"MISSING", None]
    before = raw("BR.MGETV", *keys)
    expected = applied_values(cmd, keys, before)
    if stage in ("join", "exit"):
        # Dataset identity is part of a subscription even when its name is reused.
        peer = flows[2 if stage == "join" else 1]
        stamps = [marker(s["stamp"]).dataset.hex() for s in peer.current()[0]["sides"]]
        label, owner, row = json.loads(expected[0])
        assert row == [*peer.route, *stamps]
        if stage == "join":
            assert label == "J24" and owner[:4] == list(flows[0].route)
        else:
            assert label == "X24" and owner == before[6][0].hex()
    if stage == "publish":
        # Decode the wire representation without trusting Dynamic's projection.
        data = expected[keys.index(q.prefix+b"op:"+JOB.hex().encode())]
        fields = json.loads(data)
        assert fields[0] == "B24" and fields[1] == JOB.hex()
        assert fields[5] == [[e.topic.hex(), e.payload.hex()] for e in EVENTS]
        binding = bytes.fromhex(fields[6])
        assert binding == before[keys.index(q.prefix+b"head24")][0]
        assert len(binding) == 40 and int.from_bytes(binding[:8], "big") == 2
    if stage in ("activate", "add", "remove"):
        number = 1 if stage == "activate" else 2
        raw_version = expected[0]
        assert raw_version[:3] == b"V24" and raw_version[-32:] == sha256(raw_version[:-32]).digest()
        if stage == "activate":
            assert before[6][0] is None and raw_version[3:43] == bytes(40)
            assert keys[7] == q._keys(b"\0p21:roster")[3]
            assert expected[7] == before[7][0]
        else:
            assert before[6][0] == raw_version[3:43]
        assert expected[6] == number.to_bytes(8, "big")+raw_version[-32:]
        tag, producer, members = json.loads(raw_version[43:-32])
        assert tag == "S21" and producer[:4] == list(flows[0].route)
        expected_members = flows[2:] if stage == "remove" else flows[1:]
        assert [m[1] for m in members] == [c.consumer.hex() for c in expected_members]
    for key, row in zip(keys, before, strict=True):
        assert raw("BR.GET", key) == raw("BR.GET", key) == row[0]
    return Case(point, stage, flows, cmd, keys, before, Expect(len(keys), True))


def check_history(flows, stage, committed):
    """Derive the only valid version, membership and historical credits from the cut."""
    p, a, b = flows
    later = [a, b]
    if stage == "activate" and not committed:
        fails(Isolated, lambda: Dynamic(p))
        s = Stream(p)
        eid = s.queue.outbox.event_id(OLD, 0)
        assert s.report(eid, later) == {a.consumer: "unstarted", b.consumer: "delivered"}
        assert score(a) is None and score(b) == b"25"
        assert publish(s, b"still-p21")
        return

    fails(Isolated, lambda: Stream(p))
    s = Dynamic(p)
    eid = s.queue.outbox.event_id(OLD, 0)
    joining = stage in ("join", "add", "publish")
    prior = [a] if joining else [a, b]
    version = 1
    if joining:
        added = stage == "publish" or stage == "add" and committed
        later = [a, b] if added else [a]
        version += int(added)
        expected = "active" if added else "absent" if stage == "join" and not committed else "joining"
        assert s.status(b) == expected
        assert s.status(a) == "active"
    elif stage != "activate":
        removed = stage != "remove" or committed
        exited = stage in ("summary", "final") or stage == "exit" and committed
        later = [b] if removed else [a, b]
        version += int(removed)
        assert s.status(a) == ("exited" if exited else "draining" if removed else "active")
        assert s.status(b) == "active"
    assert s.version == version and s.consumers == tuple(c.consumer for c in later)
    assert s.version_of(eid) == 1 and s.roster(eid) == tuple(c.consumer for c in prior)

    credited = stage in ("exit", "summary", "final")
    before = {a.consumer: "delivered" if credited else "unstarted"}
    if not joining:
        before[b.consumer] = "delivered"
    assert s.report(eid, prior) == before
    expected = {"summary": ("pending", "confirmable"),
                "final": ("confirmable", "delivered")}.get(stage, ("new", "new"))
    assert s.audit(eid, prior) == expected[committed]
    assert score(a) == (b"10" if credited else None)
    assert score(b) == (None if joining else b"25")
    pending = set() if stage == "final" and committed else {eid}
    if stage == "publish":
        record = s.queue.lookup(JOB)
        if committed:
            assert record.events == EVENTS and record.result == b"ok"
            for i in range(2):
                item = s.queue.outbox.event_id(JOB, i)
                assert s.version_of(item) == 2 and s.roster(item) == (a.consumer, b.consumer)
                assert s.report(item, later) == {a.consumer: "unstarted", b.consumer: "unstarted"}
                pending.add(item)
        else:
            assert record is None
    assert set(s.pending()) == pending

    if stage == "remove" and committed:
        unchanged = p.current()
        fails(Pending, lambda: s.exit(a))
        assert p.current() == unchanged
    if stage == "exit":
        # Separate authorization of the historical summary. The removed member
        # is still necessary even after its exit marker has been committed.
        fails(Isolated, lambda: s.confirm(eid, [b], LEASE))
        assert s.confirm(eid, prior, LEASE)
        assert s.audit(eid, prior) == "delivered"
        assert score(a) == b"10" and score(b) == b"25"
    probe = publish(s, b"fresh")
    assert s.roster(probe) == tuple(c.consumer for c in later) and s.version_of(probe) == version
    assert s.report(probe, later) == {c.consumer: "unstarted" for c in later}


def verify(case, warm, fresh, *, expected=None):
    cmd, keys, before = case.cmd, case.keys, case.before
    control, index = actor(case.flows, case.stage)
    client = control.sites[index].queue.client
    status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    print("P24 receipt", case.point, case.stage, cmd[-1].decode(), status[0], flush=True)
    assert status[0] in (b"COMMITTED", b"MISSING")
    committed = status[0] == b"COMMITTED"
    assert expected is None or committed == expected
    after = fresh("BR.MGETV", *keys)
    assert warm("BR.MGETV", *keys) == after
    for key, row in zip(keys, after, strict=True):
        assert fresh("BR.GET", key) == warm("BR.GET", key) == row[0]
    initial = control.current()
    report = inspect(control)
    if case.stage == "join":
        p, a, b = case.flows
        current = Dynamic(p)
        fails(InFlight, lambda: current.status(b))
        assert current.roster(current.queue.outbox.event_id(OLD, 0)) == (a.consumer,)
    else:
        fails(InFlight, lambda: Dynamic(control))
    assert control.current() == initial and report.index == index
    if committed:
        assert case.expected == status[1]
        assert [row[0] for row in after] == applied_values(cmd, keys, before)
        assert [row[1] for row in after] == status[1][1]
        if case.stage == "activate":
            assert after[7][0] == before[7][0] and after[7][1] != before[7][1]
        assert (report.outcome, report.receipt) == ("committed", "applied")
        resolve(control, report)
        result = client.resolve(cmd[-1])
        assert result.applied and list(result.versions) == status[1][1]
        assert client.pending() == []
    else:
        assert status[1] is None and after == before
        assert (report.outcome, report.receipt) == ("pending", "missing")
        fails(Isolated, lambda: resolve(control, report))
        assert control.current() == initial
        assert fails(Unresolved, lambda: client.resolve(cmd[-1])).reason == "MISSING"
        # The private writer is already dead and this fixture owns the
        # original endpoints. Fence the old generation before any new work.
        control.freeze()
        assert control.rotate(control.preview()["plan"]) == 2
        ticket, = client.pending()
        assert ticket.id == cmd[-1]
    check_history(case.flows, case.stage, committed)
    for c in case.flows:
        assert inspect(c).outcome == "clear"
        Evidence(c).require_consistent()
    if not committed:
        assert client.pending() == [ticket]
    print("P24 verified", case.point, case.stage, cmd[-1].decode(), report.outcome, flush=True)
    return committed


def child(root, stage, port):
    with Raw(port) as raw:
        flows = open_flows(root, raw, root.name.encode(), provision=True)

        def pause(send, cmd):
            # A private test rendezvous, never the application journal.
            (root/"frame").write_text(json.dumps([part.hex() for part in cmd]))
            (root/"ready").touch()
            wait((root/"go").exists, timeout=60)
            assert Expect(WIDTH[stage], True) == send(cmd)
            (root/"sent").touch()
            wait(lambda: False, timeout=60)

        issue(flows, stage, pause)


def kill_one(root, point, stage, port, warm, fresh):
    root.mkdir()
    with subprocess.Popen([sys.executable, __file__, str(root), stage, str(port)]) as worker:
        try:
            wait((root/"ready").exists, worker)
            cmd = tuple(bytes.fromhex(part) for part in json.loads((root/"frame").read_text()))
            flows = open_flows(root, warm, root.name.encode(), provision=False)
            case = snapshot(point, stage, flows, warm, cmd)
            if point == "after":
                (root/"go").touch()
                wait((root/"sent").exists, worker)
        finally:
            if worker.poll() is None:
                crash(worker)
    # Reopen every control and client journal from the original directories.
    case.flows = open_flows(root, warm, root.name.encode(), provision=False)
    verify(case, warm, fresh, expected=point == "after")


def workers(memory):
    with ExitStack() as stack:
        root = Path(stack.enter_context(TemporaryDirectory(prefix="p24-crash-")))
        if memory:
            backend = "backend=memory"
        else:
            pd = stack.enter_context(tikv())
            split(pd)
            backend = f"pd_endpoints={pd}"
        port = stack.enter_context(valkey(backend, "cache_entries=64"))
        other = port if memory else stack.enter_context(valkey(backend))
        warm, fresh = [stack.enter_context(Raw(p)) for p in (port, other)]
        for stage in WIDTH:
            for point in ("before", "after"):
                with diagnose(warm, point, stage):
                    kill_one(root/f"{point}-{stage}", point, stage, port, warm, fresh)
        if not memory:
            assert_boundary(pd)
        print("P24", "memory" if memory else "TiKV", len(WIDTH)*2, "client crashes passed")


if __name__ == "__main__":
    if len(sys.argv) == 4:
        child(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]))
    else:
        assert sys.argv[1:] in ([], ["--memory"])
        workers(True)
        if len(sys.argv) == 1:
            workers(False)
