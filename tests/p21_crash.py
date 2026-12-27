"""Recover a killed worker without reconstructing or retrying its write."""
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

from gate import crash
from p21_stream import routes, Stream, both, fails, Isolated, inspect, resolve, Raw
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, Pending
from stack import wait


CASES = ("plan", "join", "ready", "publish", "project", "consume", "ack", "sqlite", "summary", "final")
JOB = b"order\xff"


def task(cases, stage):
    p, a, b = cases
    if stage in ("join", "project", "consume", "ack"):
        return a
    return b if stage == "sqlite" else p


def matches(frame, stage):
    if frame[0] != b"BR.APPLYV":
        return False
    first = frame[2]
    if stage in ("plan", "join", "ready"):
        job = b"\0p21:ready" if stage == "ready" else b"\0p21:roster"
        return first.endswith(b":done:"+job.hex().encode())
    if stage == "publish":
        return b":lease:" in first and frame[4] == b"DEL"
    if stage == "project":
        return b":done:" in first and len(first.rsplit(b":", 1)[1]) == 64
    if stage in ("consume", "summary"):
        return b":inbox:" in first
    return b":relay:" in first and frame[5][:1] == b"D"


def child(folder, point, *addresses):
    with ExitStack() as stack:
        ports = list(map(int, addresses))
        peers = [stack.enter_context(Raw(port)) for port in ports]
        flows = routes(Path(folder), ports, tag=point.encode(), provision=False, peers=peers)
        p, a, b = flows
        when, stage = point.split("-")
        actor = task(flows, stage)

        def halt():
            (Path(folder)/"halted").touch()
            wait(lambda: False, timeout=60)

        if stage == "sqlite":
            stream = Stream(p)
            eid = stream.queue.outbox.event_id(JOB, 0)
            y = stream.subscribe(b)
            box = y._flow.inbox
            if when == "before":
                inside = box.inbox._inside

                def staged(*args):
                    inside(*args)
                    halt()
                box.inbox._inside = staged
            else:
                box.finish = lambda *args: halt()
            y.deliver(eid, 1300, **MAIL)
            raise AssertionError("missed SQLite boundary")

        index = int(stage in ("summary", "consume"))
        client = actor.sites[index].queue.client
        send = client._request

        def hook(frame):
            if not matches(frame, stage):
                return send(frame)
            if when == "after":
                send(frame)
            halt()
        client._request = hook
        if stage in ("plan", "join", "ready"):
            Stream.enroll(p, [a, b])
        else:
            stream = Stream(p)
            eid = stream.queue.outbox.event_id(JOB, 0)
            if stage == "publish":
                publish(stream, JOB)
            elif stage in ("summary", "final"):
                stream.confirm(eid, [a, b], 1300)
            else:
                stream.subscribe(a).deliver(eid, 1300, **CREDIT)
    raise AssertionError("missed worker boundary")


def scenario(root, ports, peers, point):
    folder = root/point
    folder.mkdir()
    when, stage = point.split("-")
    flows = routes(folder, ports, tag=point.encode(), peers=peers)
    p, a, b = flows
    preparing = stage in ("plan", "join", "ready")
    if not preparing:
        stream = Stream.enroll(p, [a, b])
        if stage != "publish":
            eid = publish(stream, JOB)
            if stage in ("summary", "final"):
                assert stream.subscribe(a).deliver(eid, 60000, **CREDIT)
                assert stream.subscribe(b).deliver(eid, 60000, **MAIL)

    with subprocess.Popen([sys.executable, __file__, str(folder), point, *map(str, ports)]) as proc:
        try:
            wait((folder/"halted").exists, proc)
        finally:
            if proc.poll() is None:
                crash(proc)
    flows = routes(folder, ports, tag=point.encode(), provision=False, peers=peers)
    p, a, b = flows
    actor = task(flows, stage)
    # The other subscriber progresses even while this control log is unsettled.
    if actor is not p and not preparing:
        stream = Stream(p)
        other, options = (a, CREDIT) if actor is b else (b, MAIL)
        assert stream.subscribe(other).deliver(eid, 60000, **options)
        fails(Isolated, lambda: stream.confirm(eid, [a, b], 60000))
    report = inspect(actor)
    if when == "before":
        assert report.outcome == "pending"
        actor.freeze()
        assert actor.rotate(actor.preview()["plan"]) == 2
    else:
        assert report.outcome == "committed"
        resolve(actor, report)

    if preparing:
        stream = Stream.enroll(p, [a, b])
        eid = publish(stream, JOB)
    else:
        stream = Stream(p)
        if stage == "publish":
            if when == "before":
                assert stream.queue.lookup(JOB) is None and not list(stream.pending())
                eid = publish(stream, b"different")
            else:
                eid = stream.queue.outbox.event_id(JOB, 0)

    for c, options in ((a, CREDIT), (b, MAIL)):
        sub = stream.subscribe(c)
        key = sub._projection(eid)[1]
        wait(lambda: (state := sub._flow.box.state(key)) is None or state.owner is None)
        phase = sub.audit(eid)
        if c is actor and not preparing:
            expected = {"project": ("unstarted", "new"), "consume": ("pending", "confirmable"),
                        "sqlite": ("pending", "confirmable"), "ack": ("confirmable", "delivered")}
            assert phase == expected[stage][when == "after"], (point, phase)
        if phase == "delivered":
            continue
        if phase in ("new", "unstarted"):
            assert sub.deliver(eid, 60000, **options)
        else:
            handle = sub.claim(eid, 60000)
            if phase == "confirmable":
                sub.resume(handle)
            else:
                assert phase == "pending"
                fails(Pending, lambda: sub.resume(handle))
                assert sub.retire(handle, sub.attempt(eid).nonce) is None
                sub.process(handle, **options)

    wait(lambda: stream.queue.outbox.state(eid).owner is None)
    state = stream.audit(eid, [a, b])
    if stage in ("summary", "final"):
        expected = {"summary": ("pending", "confirmable"), "final": ("confirmable", "delivered")}
        assert state == expected[stage][when == "after"]
        if state == "pending":
            assert not stream.retire(eid, [a, b], stream.attempt(eid).nonce, 60000)
    assert stream.confirm(eid, [a, b], 60000)
    assert stream.audit(eid, [a, b]) == "delivered"
    assert (score(a), score(b)) == (b"10", b"25")
    print("P21 killed", point, "passed")


def check(root, ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        for stage in CASES:
            for when in ("before", "after"):
                scenario(root, ports, peers, when+"-"+stage)


if __name__ == "__main__":
    if len(sys.argv) > 2:
        child(*sys.argv[1:])
    else:
        both(check)
