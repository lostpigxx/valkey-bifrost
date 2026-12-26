"""Ten SDK transitions at seven real TiKV boundaries plus three-replica recovery."""
from binascii import crc_hqx
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from module import Client as Raw, valkey
from p4_commit import AFTER, BEFORE, inject
from p4_quorum import run, interrupt
from p14_client import Unresolved, fails
from p15_queue import JOB, Queue
from p16_history import Capture, Session, capture
from bifrost_business import Adjust, SetValue, Event
from regions import split, local_api
from restore import ctl
from stack import tikv, wait

KINDS = ("claim", "renew", "ack", "complete", "conflict", "publish",
         "dispatch", "extend", "release", "consume")
OP = b"invoice"


class Expect:
    """The PD timestamp in a successful reply is unknown until the real commit."""
    def __init__(self, n, success):
        self.n, self.success = n, int(success)

    def __eq__(self, value):
        return (isinstance(value, list) and len(value) == 2 and value[0] == self.success
                and isinstance(value[1], list) and len(value[1]) == self.success*self.n)


def prepare(folder, raw, name, kind):
    q = Queue(Session(folder/"journal", raw), name)
    plan = Queue(Capture(folder/"journal", raw), name)
    slot = crc_hqx(q.prefix[1:-2], 0) % 16384
    assert q.enqueue(JOB, b"work")
    stock, credits, order, consumed = [q.business_key(k) for k in
                                        (b"stock", b"credits", b"order", b"inbox")]
    assert raw("BR.SET", stock, 1, "PX", 900000) == "OK"
    changes = (SetValue(b"order", b"paid", None), Adjust(b"stock", -1, minimum=0),
               Adjust(b"credits", 10))
    events = (Event(b"paid", b"\0"),)
    eid = q.outbox.event_id(OP, 0)
    delivery_key = q.outbox._keys(eid)[0][0]
    keys = [*q._keys(JOB), stock, credits, order, consumed, q._operation_key(OP), eid, delivery_key]
    if kind == "claim":
        cmd = capture(lambda: plan.claim(JOB, 900000))
    else:
        h = q.claim(JOB, 800000)
        if kind == "renew":
            cmd = capture(lambda: plan.renew(h, 900000))
        elif kind == "ack":
            cmd = capture(lambda: plan.ack(h, b"ok", changes=changes))
        elif kind in ("complete", "conflict", "publish"):
            cmd = capture(lambda: plan.complete(h, operation_id=OP, changes=changes, result=b"ok",
                                                events=() if kind == "complete" else events))
            if kind == "conflict":
                assert raw("BR.SET", stock, 1, "KEEPTTL") == "OK"
        else:
            q.complete(h, operation_id=OP, changes=changes, result=b"ok", events=events)
            if kind == "dispatch":
                cmd = capture(lambda: plan.outbox.claim(eid, 900000))
            else:
                d = q.outbox.claim(eid, 800000)
                if kind == "extend":
                    cmd = capture(lambda: plan.outbox.renew(d, 900000))
                elif kind == "release":
                    cmd = capture(lambda: plan.outbox.nack(d))
                else:
                    cmd = capture(lambda: plan.outbox.ack(d, changes=[Adjust(b"inbox", 1)]))
    before = raw("BR.MGETV", *keys)
    for _ in range(2):
        assert raw("BR.GET", stock) == before[5][0]
        assert raw("BR.GET", order) == before[7][0]
    assert cmd[0] == b"BR.APPLYV" and cmd[-2] == b"ID"
    expected = Expect(int(cmd[1]), kind != "conflict")
    return q, slot, cmd, expected, keys, before


def verify(pd, warm, fresh, kind, data, committed):
    q, slot, cmd, expected, keys, before = data
    after = fresh("BR.MGETV", *keys)
    assert warm("BR.MGETV", *keys) == after
    for i in (5, 7):
        assert warm("BR.GET", keys[i]) == after[i][0]
    assert 0 < fresh("BR.PTTL", keys[5]) <= 900000
    status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    if committed:
        assert status[0] == b"COMMITTED" and expected == status[1], status
        result = q.client.resolve(cmd[-1])
        assert result.applied == bool(expected.success)
        assert list(result.versions) == status[1][1]
        names = fresh("COMMAND", "GETKEYS", *cmd)
        if result.applied:
            assert status[1][1] == [after[keys.index(k)][1] for k in names]
        assert fresh("BR.CASDEL", cmd[2], cmd[3], "ID", cmd[-1]).startswith("-IDCONFLICT")
    else:
        assert status == [b"MISSING", None]
        assert fails(Unresolved, lambda: q.client.resolve(cmd[-1])).reason == "MISSING"
    if not committed or not expected.success:
        assert after == before
    else:
        old, values = ([row[0] for row in rows] for rows in (before, after))
        expected_values = old.copy()
        if kind in ("claim", "renew", "dispatch", "extend"):
            index = 1 if kind in ("claim", "renew") else 11
            assert old[index] != values[index] and len(values[index]) == 16
            assert 0 < fresh("BR.PTTL", keys[index]) <= 900000
            expected_values[index] = values[index]
            if kind == "claim":
                expected_values[2] = b"1/3"
        elif kind in ("ack", "complete", "publish"):
            expected_values[:8] = [None, None, None, b"ok", None, b"0", b"10", b"paid"]
            if kind != "ack":
                outcome, states = q.audit(OP)
                assert outcome.result == b"ok" and outcome.job == JOB
                assert states == (("pending",) if kind == "publish" else ())
                expected_values[9] = values[9]
                if kind == "publish":
                    expected_values[10] = b"pending"
        elif kind == "release":
            expected_values[11] = None
        elif kind == "consume":
            expected_values[8] = b"1"
            expected_values[10:] = [b"delivered", None]
            assert q.audit(OP)[1] == ("delivered",)
        assert values == expected_values, kind
    assert "checked records=" in ctl(pd, slot, "check", 1, 1)
    assert fresh("BR.SET", q.business_key(b"unrelated"), b"new") == "OK"


def cases(folder, pd, warm, fresh):
    slots = set()
    pending = []
    for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i == 1:
            separated = split(pd)
            api = local_api(pd)
            cut = "0800000000000000F8"
            api("regions/split", {"split_keys": [cut]})

            def divided():
                return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
            wait(divided)
        for j, kind in enumerate(KINDS):
            name = f"run-{i}-{j}".encode()
            while crc_hqx(b"bfq:"+name.hex().encode(), 0) % 16384 in slots:
                name += b"x"
            data = prepare(folder, warm, name, kind)
            assert data[1] not in slots
            slots.add(data[1])
            print("inject", point, kind)
            inject(pd, point, data[2], data[3])
            if point in BEFORE:
                pending.append((point, kind, data))
                deadline = time.monotonic()+21
            else:
                verify(pd, warm, fresh, kind, data, True)
                print(point, kind, "passed")
    time.sleep(max(0, deadline-time.monotonic()))
    for point, kind, data in pending:
        verify(pd, warm, fresh, kind, data, False)
        print(point, kind, "passed")
    assert len(slots) == 70 and separated() and divided()
    print("70 SDK commit boundaries passed")


def quorum(pd, api, nodes, warm, majority, folder):
    name, kind = (b"lost-majority", "publish") if majority else (b"new-leader", "consume")
    data = prepare(folder, warm, name, kind)
    cmd, expected, keys = data[2:5]
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, ("BR.GET", keys[5]), expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
        fresh.conn.settimeout(25)
        status = fresh("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
        committed = status[0] == b"COMMITTED"
        assert committed or reply != expected
        verify(pd, warm, fresh, kind, data, committed)
        print(name, kind, "leader", victim, "confirmed", expected == reply, status[0], "passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p16-commit-") as tmp:
        with tikv() as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as a, \
                valkey(f"pd_endpoints={pd}") as b, Raw(a) as warm, Raw(b) as fresh:
            cases(Path(tmp), pd, warm, fresh)
        run(Path(tmp), scenario=quorum)
