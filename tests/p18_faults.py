"""Original guarded SDK frames, 15 operations x 7 commit points and three voters."""
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from module import Client as Raw, valkey
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import run, interrupt
from p16_faults import Expect, Session
from p17_faults import slot, applied_values
from p18_control import Control, ROUTE, Queue
from p18_guard import publish, Relay, OPTIONS, intercept, fails, SetValue
from p18_restore import Paused
from bifrost_business import Adjust, Event
from bifrost_evidence import Evidence
from bifrost_recovery import inspect, resolve
from regions import BOUNDARY, split, local_api, assert_boundary
from restore import ctl
from stack import tikv, wait


CASES = ("enqueue", "claim", "publish", "grant", "renew", "release", "reserve",
         "credit", "batch", "block", "permit", "ack", "conflict", "rotate0", "rotate1")
LEASE = 800000


@dataclass
class Case:
    kind: str
    c: Control
    cmd: tuple
    expected: Expect
    keys: list
    before: list
    eid: bytes


def prepare(root, warm, tag, kind):
    src = Queue(Session(root/"src", warm), b"s"+tag)
    dst = Queue(Session(root/"dst", warm), b"t"+tag)
    c = Control(root/tag.decode(), src, dst, **ROUTE)
    c.provision()
    w = Relay(c)
    q, box = w.queue, w.box
    s, t = c.sites
    job = b"\0order"
    eid = box.event_id(job, 0)
    if kind == "enqueue":
        cmd = intercept(s, lambda: q.enqueue(job, job))
    elif kind in ("claim", "publish"):
        assert q.enqueue(job, job)
        if kind == "claim":
            cmd = intercept(s, lambda: q.claim(job, LEASE))
        else:
            h = q.claim(job, LEASE)
            cmd = intercept(s, lambda: q.complete(h, operation_id=job, events=[Event(b"paid", job)],
                                                   changes=[Adjust(b"orders", 1)]))
    elif kind == "conflict":
        k = q.business_key(b"orders")
        stale = q.client.read("BR.GETV", k)[1]
        assert publish(q, job) == eid
        cmd = intercept(s, lambda: q.client.applyv((k, stale, "SET", b"99"), label=b"conflict"))
    else:
        assert publish(q, job) == eid
        if kind == "grant":
            cmd = intercept(s, lambda: box.claim(eid, LEASE))
        elif kind.startswith("rotate"):
            assert w.deliver(eid, LEASE, **OPTIONS)
            c.freeze()
            plan = c.preview()["plan"]
            cmd = intercept(c.sites[int(kind[-1])], lambda: c.rotate(plan))
        else:
            d = box.claim(eid, LEASE)
            if kind == "renew":
                cmd = intercept(s, lambda: box.renew(d, LEASE))
            elif kind == "release":
                cmd = intercept(s, lambda: box.nack(d))
            elif kind == "reserve":
                cmd = intercept(s, lambda: w.process(d, **OPTIONS))
            elif kind in ("credit", "batch"):
                changes = list(OPTIONS["changes"])
                if kind == "batch":
                    changes += [SetValue(bytes([k]), b"\0\xff") for k in range(8)]
                cmd = intercept(t, lambda: w.process(d, changes=changes))
            elif kind == "ack":
                fails(InterruptedError, lambda: Paused(c).process(d, **OPTIONS))
                cmd = intercept(s, lambda: w.resume(d))
            else:
                assert kind in ("block", "permit")

                def stop(*args):
                    raise InterruptedError()
                w.inbox.consume = stop
                fails(InterruptedError, lambda: w.process(d, **OPTIONS))
                nonce = w.attempt(eid).nonce
                cmd = intercept(t if kind == "block" else s, lambda: w.retire(d, nonce))
    keys = warm("COMMAND", "GETKEYS", *cmd)
    assert cmd[0] == b"BR.APPLYV" and keys[-1] in (s.key, t.key)
    assert len(keys) == int(cmd[1]) and (kind != "batch" or len(keys) == 12)
    before = warm("BR.MGETV", *keys)
    for key, row in zip(keys, before):
        assert warm("BR.GET", key) == warm("BR.GET", key) == row[0]
    return Case(kind, c, cmd, Expect(len(keys), kind != "conflict"), keys, before, eid)


def verify(pd, warm, fresh, case, committed):
    kind, c, cmd, keys = case.kind, case.c, case.cmd, case.keys
    status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    changed = committed and kind != "conflict"
    rows = fresh("BR.MGETV", *keys)
    assert warm("BR.MGETV", *keys) == rows
    for key, row in zip(keys, rows):
        assert warm("BR.GET", key) == row[0]
    if committed:
        assert status[0] == b"COMMITTED" and case.expected == status[1]
    else:
        assert status == [b"MISSING", None]
    if changed:
        assert [r[0] for r in rows] == applied_values(cmd, keys, case.before)
        assert [r[1] for r in rows] == status[1][1]
    else:
        assert rows == case.before
    if kind.startswith("rotate"):
        assert c.resume(c.current()[0]["plan"]) == 2
    else:
        report = inspect(c)
        if committed:
            assert report.outcome == ("committed" if changed else "conflict")
            resolve(c, report)
        else:
            assert report.outcome == "pending" and report.receipt == "missing"
            c.freeze()
            assert c.rotate(c.preview()["plan"]) == 2
    assert inspect(c).outcome == "clear"
    actual = Evidence(c).require_consistent().get(case.eid)
    expected = {"enqueue": None, "claim": None, "publish": "new" if changed else None,
                "reserve": "pending" if changed else "new", "credit": "confirmable" if changed else "pending",
                "batch": "confirmable" if changed else "pending", "block": "pending",
                "permit": "retired" if changed else "pending", "ack": "delivered" if changed else "confirmable",
                "rotate0": "delivered", "rotate1": "delivered"}.get(kind, "new")
    assert actual == expected, (kind, actual, expected)
    score = c.sites[1].queue.business_key(b"score")
    assert fresh("BR.GET", score) == warm("BR.GET", score) == (
        b"10" if actual in ("confirmable", "delivered") else None)
    for site in c.sites:
        assert "checked records=" in ctl(pd, slot(site.queue), "check", 1, 1)
    assert Relay(c).queue.enqueue(b"independent", b"ok")
    assert fresh("BR.GET", c.sites[0].queue._keys(b"independent")[0]) == b"ok"


def matrix(root, pd, warm, fresh):
    used, delayed = set(), []
    for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i == 1:
            split(pd)
            api = local_api(pd)
            cut = "0800000000000000F8"
            def divided():
                ready = [r for r in api("regions")["regions"] if (r.get("leader") or {}).get("store_id")]
                return (any(r["start_key"].upper() == BOUNDARY and r["end_key"].upper() == cut
                            for r in ready)
                        and any(r["start_key"].upper() == cut for r in ready))

            try:
                api("regions/split", {"split_keys": [cut]})
            except TimeoutError:
                print("Checking version split after a missing PD response")
            wait(divided)
        for j, kind in enumerate(CASES):
            tag = f"{i}-{j}".encode()
            while True:
                slots = {slot(Queue(None, k+tag)) for k in (b"s", b"t")}
                if len(slots) == 2 and not used & slots:
                    break
                tag += b"x"
            used.update(slots)
            case = prepare(root, warm, tag, kind)
            print("inject", point, kind)
            inject(pd, point, case.cmd, case.expected)
            if point in BEFORE:
                delayed.append((point, case))
                deadline = time.monotonic()+21
            else:
                verify(pd, warm, fresh, case, True)
                print(point, kind, "passed")
    time.sleep(max(0, deadline-time.monotonic()))
    for point, case in delayed:
        verify(pd, warm, fresh, case, False)
        print(point, case.kind, "passed")
    assert len(used) == 210 and len(delayed) == 45 and divided()
    assert_boundary(pd)
    print("105 recovery commit boundaries passed")


def quorum(pd, api, nodes, warm, majority, root):
    kind = "credit" if majority else "rotate1"
    case = prepare(root, warm, kind.encode(), kind)
    cmd = case.cmd
    read = ("BR.GET", case.c.sites[1].key)
    leader, reply = interrupt(pd, api, nodes, warm, majority, cmd, read, case.expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
        fresh.conn.settimeout(25)
        verdict = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")[0]
        committed = verdict == b"COMMITTED"
        assert committed or reply != case.expected
        verify(pd, warm, fresh, case, committed)
        print("Quorum", kind, leader, verdict, "passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p18-faults-") as folder:
        with tikv() as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as a, \
                valkey(f"pd_endpoints={pd}") as b, Raw(a) as warm, Raw(b) as fresh:
            matrix(Path(folder), pd, warm, fresh)
        run(Path(folder), scenario=quorum)
