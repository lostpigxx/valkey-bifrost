"""One 4096-event source, real protected projections, two independent credit histories."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json

from module import Client as Raw, valkey
from p21_stream import routes, fails, Isolated
from p21_independent import score, Event, SetValue, Adjust
from p22_cross import reopen, apply, plan as compact
from p25_operations import Dynamic, ProtectedQueue
from bifrost_business import Completion
from bifrost_dynamic import _head, _expect
from bifrost_evidence import Evidence
from bifrost_guard import Relay
from bifrost_replay import plan, create, Replay, _records
from bifrost_subscriptions import _append, _record, _ROSTER
from stack import tikv, wait

SIZES = (127, 128, 129, 1024, 4096)


def history(p, old, count=4096, label="P36"):
    assert count in (4096, 8192, 16384)
    stream = Dynamic.enroll(p, [old])
    q = stream.queue
    publications = {}
    # Build the long history with the same immutable completion primitive as P21.
    # Each two-event completion tests the real head in the protected transaction.
    for i in range(count//2):
        oid = b"history"+i.to_bytes(2, "big")
        events = (Event(b"one", oid), Event(b"two", oid))
        row = Completion(oid, oid, b"done", (), events, stream._active.token)
        _append(q, row, extra=[(_head(q), _expect(q, row.membership), "CHECK")])
        for j, event in enumerate(events):
            publications[q.outbox.event_id(oid, j)] = event
    assert len(publications) == count
    print(label, "publications", len(publications))
    flow = Relay(old)
    roster = flow.queue.lookup(_ROSTER)
    accepted, expected, amount = {}, [], 0
    # Construct original projections independently. Use an odd permutation so
    # publication order and receipt order disagree across every batch boundary.
    order = list(publications)
    digest = sha256(b"P24"+stream._active.token).digest()
    for i in range(count):
        eid = order[(i*173+37) % count]
        op = sha256(b"projection21:"+digest+eid).digest()
        row = _record(op, eid, (publications[eid],))
        _append(flow.queue, row, binding=roster)
        key = flow.box.event_id(op, 0)
        if i % 128 == 127:
            amount = 7000-i
            change = SetValue(b"score", str(amount).encode())
        else:
            amount += 1+i % 13
            change = Adjust(b"score", 1+i % 13)
        assert flow.deliver(key, 60000, changes=[change], result=i.to_bytes(2, "big"))
        assert score(old) == str(amount).encode()
        expected.append(amount)
        accepted[key] = eid
        if (i+1) % 512 == 0:
            print(label, "credited", i+1, amount)
    evidence = Evidence(old)
    assert list(evidence.accepted) == list(accepted)
    assert set(evidence.require_consistent().values()) == {"delivered"}
    items = [(accepted[k], intent.changes, intent.result) for k, intent in evidence.accepted.items()]
    return items, expected


def segments(p):
    c = reopen(p)
    c.freeze()
    tip = c.current()
    count = c.log.verify()["count"]
    assert count > 4096
    for keep in (3072, 1024, 1):
        apply(c, compact(c, keep=keep)["approval"], keep=keep)
        assert c.log.verify()["retained"] == keep
    files = sorted(c.log.directory.glob("*.bf22"))
    assert len(files) == 3
    for file in files:
        raw = file.read_bytes()
        file.write_bytes(raw[:-1])
        fails(Isolated, c.log.verify)
        fails(Isolated, lambda: list(c.log.history()))
        file.write_bytes(raw)
    assert c.current() == tip and c.log.verify()["count"] == count
    apply(c, compact(c)["approval"])
    assert c.log.verify()["archived"] == 0 and c.current() == tip
    print("P36 long history", count, "three segments, three corruptions")


def exercise(root, peer):
    def open_group(provision):
        return routes(root, [], peers=[peer], queue_type=ProtectedQueue, provision=provision)
    p, old, dest = open_group(True)
    items, expected = history(p, old)
    before = p.current(), old.current()
    for count in SIZES:
        draft = plan(p, dest, items[:count], batch_size=128)
        registration, pages = _records(draft["manifest"])
        sizes = [len(json.loads(page.result)[2]) for page in pages]
        assert sizes == [min(128, count-i) for i in range(0, count, 128)]
        assert json.loads(registration.result)[5:7] == [count, len(sizes)]
        print("P36 selection", count, len(sizes), draft["approval"])
    replay = create(p, dest, draft["approval"], items, batch_size=128)
    report, entries = replay._check()
    assert report["delivered"] == 0 and report["batches"] == [128]*32
    assert list(entries) == [eid for eid, _, _ in items]
    for i, (eid, changes, result) in enumerate(items):
        row, key, intent = entries[eid]
        assert (changes, result) == (intent.changes, intent.result)
        if i == 128:
            consume = replay.flow.inbox.consume
            def interrupt(*args):
                assert consume(*args)
                raise InterruptedError("lost SQLite reply")
            with patch.object(replay.flow.inbox, "consume", interrupt):
                fails(InterruptedError, lambda: replay.step(2500))
            p, old, dest = open_group(False)
            replay = Replay(p, dest)
            assert replay.status()["events"][eid.hex()] == "confirmable"
            wait(lambda: replay.flow.box.state(key).owner is None)
            with patch.object(replay.flow.inbox, "consume", side_effect=AssertionError("double credit")):
                assert replay.step()["delivered"] == 129
        else:
            # Exercise the underlying guarded state transitions individually,
            # with full independent Replay audits at the selected boundaries.
            _append(replay.flow.queue, row, binding=replay.registration)
            assert replay.flow.deliver(key, 60000, changes=changes, result=result)
        assert score(dest) == str(expected[i]).encode()
        if i+1 in SIZES:
            p, old, dest = open_group(False)
            replay = Replay(p, dest)
            current = replay.status()
            assert current["delivered"] == i+1
            assert current["next"] == (items[i+1][0].hex() if i+1 < len(items) else None)
            print("P36 reconstructed", i+1, expected[i], eid.hex())
    last = dest.current()
    assert replay.batch() == current and dest.current() == last
    assert before == (p.current(), old.current())
    assert [v.result for v in Evidence(dest).accepted.values()] == [i.to_bytes(2, "big") for i in range(4096)]
    assert score(dest) == score(old) == b"2905"
    assert set(Dynamic(p).pending()) == set(entries)
    segments(p)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
        exercise(Path(tmp), peer)
