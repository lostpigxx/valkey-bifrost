"""Exercise real protected multicast frames at seven TiKV commit boundaries."""
from binascii import crc_hqx
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from module import valkey
from diagnostics import diagnose
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import run, interrupt
from p16_faults import Expect
from p16_history import Prepared, capture
from p17_faults import applied_values, slot
from p21_stream import routes, Stream, Raw, Isolated, fails, inspect, resolve
from p21_crash import matches, task, JOB, CASES
from p21_independent import CREDIT, MAIL, score
from p21_publish import publish, Event
from bifrost_p20 import ProtectedQueue
from bifrost_evidence import Evidence
from regions import split, assert_boundary
from restore import ctl
from stack import tikv


LEASE = 900000


@dataclass
class Case:
    stage: str
    flows: list
    eid: bytes | None
    cmd: tuple
    keys: list
    before: list
    expected: Expect


def prepare(root, warm, tag, stage):
    flows = routes(root, [], tag=tag, peers=[warm], external=False, queue_type=ProtectedQueue)
    p, a, b = flows
    control = task(flows, stage)
    client = control.sites[int(stage in ("consume", "summary"))].queue.client
    original = client._request

    def pause(frame):
        if matches(frame, stage):
            raise Prepared(frame)
        return original(frame)

    client._request = pause
    eid = None

    def issue():
        nonlocal eid
        stream = Stream.enroll(p, [a, b])
        eid = stream.queue.outbox.event_id(JOB, 0)
        if stage == "publish":
            q = stream.queue
            assert q.enqueue(JOB, JOB)
            stream.complete(q.claim(JOB, LEASE), operation_id=JOB, events=[Event(b"one", JOB),
                                                                          Event(b"two", JOB)])
            raise AssertionError("missing publish")
        assert publish(stream, JOB) == eid
        # The sibling had already acknowledged this event before the injected failure.
        assert stream.subscribe(b).deliver(eid, LEASE, **MAIL)
        assert stream.subscribe(a).deliver(eid, LEASE, **CREDIT)
        stream.confirm(eid, [a, b], LEASE)

    try:
        cmd = capture(issue)
    finally:
        client._request = original
    keys = warm("COMMAND", "GETKEYS", *cmd)
    assert cmd[0] == b"BR.APPLYV" and keys[-1].endswith(b":dataset18")
    width = {"plan": 7, "join": 7, "ready": 8, "publish": 12, "project": 10,
             "consume": 4, "ack": 6, "summary": 3, "final": 6}
    assert len(keys) == int(cmd[1]) == width[stage]
    before = warm("BR.MGETV", *keys)
    for k, row in zip(keys, before, strict=True):
        assert warm("BR.GET", k) == warm("BR.GET", k) == row[0]
    return Case(stage, flows, eid, cmd, keys, before, Expect(len(keys), True))


def verify(pd, warm, fresh, case, committed, point):
    key, rid = case.cmd[2],case.cmd[-1]
    with diagnose(fresh,"P21",f"{point}/{case.stage}",(key,rid)):
        check_recovery(pd,warm,fresh,case,committed)


def check_recovery(pd, warm, fresh, case, committed):
    stage, cmd, keys, before = case.stage, case.cmd, case.keys, case.before
    p, a, b = case.flows
    control = task(case.flows, stage)
    status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    after = fresh("BR.MGETV", *keys)
    assert warm("BR.MGETV", *keys) == after
    for k, row in zip(keys, after, strict=True):
        assert fresh("BR.GET", k) == warm("BR.GET", k) == row[0]
    report = inspect(control)
    if committed:
        assert status[0] == b"COMMITTED" and case.expected == status[1]
        assert [row[0] for row in after] == applied_values(cmd, keys, before)
        assert [row[1] for row in after] == status[1][1]
        assert report.outcome == "committed"
        resolve(control, report)
    else:
        assert status == [b"MISSING", None] and after == before
        assert report.outcome == "pending"
        control.freeze()
        assert control.rotate(control.preview()["plan"]) == 2
    if stage in ("plan", "join", "ready"):
        if stage != "ready" or not committed:
            fails(Isolated, lambda: Stream(p))
        assert Stream.enroll(p, [a, b]).consumers == (a.consumer, b.consumer)
    else:
        stream = Stream(p)
        eid = case.eid
        if stage == "publish":
            assert (stream.queue.lookup(JOB) is not None) == committed
            assert len(list(stream.pending())) == 2*committed
        else:
            outcomes = {"project": ("unstarted", "new"), "consume": ("pending", "confirmable"),
                        "ack": ("confirmable", "delivered"), "summary": ("delivered", "delivered"),
                        "final": ("delivered", "delivered")}
            left = outcomes[stage][committed]
            assert stream.report(eid, [b, a]) == {a.consumer: left, b.consumer: "delivered"}
            aggregate = {"summary": ("pending", "confirmable"),
                         "final": ("confirmable", "delivered")}.get(stage, ("new", "new"))
            assert stream.audit(eid, [a, b]) == aggregate[committed]
            assert score(a) == (b"10" if left in ("confirmable", "delivered") else None)
            assert score(b) == b"25"
    for flow in (p, a, b):
        assert inspect(flow).outcome == "clear"
        Evidence(flow).require_consistent()
    for site in control.sites:
        assert "checked records=" in ctl(pd, slot(site.queue), "check", 1, 1)
    assert Stream(p).queue.enqueue(b"later", b"probe")


def matrix(root, pd, warm, fresh):
    used, delayed = set(), []
    for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i == 1:
            split(pd)
        for stage in CASES:
            if stage == "sqlite":
                continue
            tag = f"{i}-{stage}-".encode()
            while True:
                names = [side+tag+str(j).encode() for side in (b"s", b"t") for j in range(3)]
                slots = {crc_hqx(b"bfq20:"+n.hex().encode(), 0) % 16384 for n in names}
                if len(slots) == 6 and not used & slots:
                    break
                tag += b"x"
            used.update(slots)
            case = prepare(root, warm, tag, stage)
            print("P21 inject", point, stage, case.cmd[-1])
            inject(pd, point, case.cmd, case.expected)
            if point in BEFORE:
                delayed.append((point, case))
                limit = time.monotonic()+21
            else:
                verify(pd, warm, fresh, case, True, point)
                print("P21", point, stage, "passed")
    time.sleep(max(0, limit-time.monotonic()))
    for point, case in delayed:
        verify(pd, warm, fresh, case, False, point)
        print("P21", point, case.stage, "passed")
    assert_boundary(pd)
    assert len(used) == 378 and len(delayed) == 27
    print("P21 63 multicast boundaries passed")


def quorum(pd, api, nodes, warm, majority, root):
    stage = "consume" if majority else "final"
    case = prepare(root, warm, stage.encode(), stage)
    leader, reply = interrupt(pd, api, nodes, warm, majority, case.cmd, ("BR.GET", case.keys[-1]),
                              case.expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
        fresh.conn.settimeout(25)
        status = fresh("BR.RESULT", case.cmd[2], case.cmd[-1], "WITHSTATUS")[0]
        committed = status == b"COMMITTED"
        assert committed or reply != case.expected
        verify(pd, warm, fresh, case, committed, 'quorum')
        print("P21 quorum", stage, leader, status, "passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p21-fault-") as folder:
        with tikv() as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as x, \
                valkey(f"pd_endpoints={pd}") as y, Raw(x) as a, Raw(y) as b:
            matrix(Path(folder), pd, a, b)
        run(Path(folder), scenario=quorum)
