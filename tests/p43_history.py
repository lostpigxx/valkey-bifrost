"""Actual protected credits and ordered reconstruction across three R31 sizes."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from module import Client, valkey
from p16_model import ServerError, Session
from p21_stream import routes, fails, Isolated, Unresolved, answer
from p22_cross import checkpoint, reopen, apply, plan as compact
from p36_history import history, ProtectedQueue, score, Evidence, Dynamic
from bifrost_replay import Replay, plan, create, resume, _records
from bifrost_retention import retention
from bifrost_subscriptions import _append
from stack import tikv, wait


class HistorySession(Session):
    """Use the original committed receipt, never send a second write."""
    def write(self, command, *args, **options):
        try:
            return super().write(command, *args, **options)
        except Unresolved as exc:
            if not isinstance(exc.reason, ServerError) or not str(exc.reason).startswith("UNKNOWN "):
                raise
            t = exc.ticket
            print("P43 unknown", t.id.hex())
            result = self.resolve(t.id, refresh=True)
            assert result.ticket == t and result.applied and result.versions
            print("P43 resolved", t.id.hex(), "committed")
            return result


def archives(root, source, n):
    c = reopen(source)
    c.freeze()
    tip = c.current()
    count = c.log.verify()["count"]
    backup = root/"history.c19"
    print("P43 checking archive", n, count)
    trusted = checkpoint(c, backup)

    def layout(keep):
        apply(c, compact(c, keep=keep)["approval"], keep=keep)
        state = c.log.verify()
        assert state["retained"] == (keep or count) and c.current() == tip
        print("P43 retained", n, state["retained"])

    def review(**opts):
        return retention(c, backup, trusted, **opts)

    def execute(**opts):
        return review(approval=review(**opts)["approval"], **opts)

    layout(n//2)
    execute(action="hold", name="recovery")
    layout(n//4)
    layout(1)
    files = sorted(c.log.directory.glob("*.bf22"))
    assert len(files) == 3 and not review()["remove"]
    for index, f in enumerate(files, 1):
        raw = f.read_bytes()
        f.write_bytes(raw[:-1])
        fails(Isolated, c.log.verify)
        fails(Isolated, review)
        f.write_bytes(raw)
        print("P43 segment checked", n, index)
    layout(None)
    layout(1)
    view = review()
    held, = view["holds"]["recovery"]
    assert len(view["remove"]) == 2 and held not in view["remove"]
    assert len(execute()["removed"]) == 2
    assert not review()["remove"]
    execute(action="release", name="recovery")
    assert execute()["removed"] == [held]
    assert not review()["remove"]
    assert checkpoint(c, root/"after.c19") == trusted and c.current() == tip
    assert len(list(c.log.directory.glob("*.bf22"))) == 1
    print("P43 archive", n, count, trusted, "3 damaged 1 pinned 3 collected 1 active")


def exercise(root, peer, n):
    def group(provision=False):
        with patch("p21_stream.Session", HistorySession):
            return routes(root, [], peers=[peer], queue_type=ProtectedQueue, provision=provision)
    p, old, dest = group(True)
    # Exercise the same read-only settlement even when storage is healthy.
    # The synthetic loss occurs only after a real positive APPLYV reply.
    dropped = []
    def uncertain(send, frame):
        response = send(frame)
        if frame[0] == b"BR.APPLYV" and not dropped:
            assert response[0] == 1
            dropped.append(frame[-1])
            raise ServerError("UNKNOWN test reply lost")
        return response
    with answer(p.sites[0].queue.client, uncertain):
        items, amounts = history(p, old, n, "P43")
    assert len(dropped) == 1
    before = p.current(), old.current()
    draft = plan(p, dest, items, batch_size=128)
    registration, pages = _records(draft["manifest"])
    assert json.loads(registration.result)[5:7] == [n, n//128]
    assert [len(json.loads(page.result)[2]) for page in pages] == [128]*(n//128)
    # Stop after a real durable page. Reject both a premature read and a
    # successor with a different approval before filling the exact prefix.
    def stage(queue, row, **kw):
        _append(queue, row, **kw)
        if row == pages[len(pages)//2]:
            raise InterruptedError("page committed")
    with patch("bifrost_replay._append", stage):
        fails(InterruptedError, lambda: create(p, dest, draft["approval"], items, batch_size=128))
    p, old, dest = group()
    initial = dest.current()
    fails(Isolated, lambda: Replay(p, dest))
    fails(Isolated, lambda: resume(p, dest, draft, "0"*64))
    assert dest.current() == initial and score(dest) is None
    replay = resume(p, dest, draft, draft["approval"])
    report, entries = replay._check()
    assert report["delivered"] == 0 and report["batches"] == [128]*(n//128)
    assert list(entries) == [eid for eid, _, _ in items]
    print("P43 pages", n, len(pages), len(pages)//2+1, draft["approval"])
    digest = sha256()
    for i, (eid, changes, result) in enumerate(items):
        row, key, intent = entries[eid]
        assert (changes, result) == (intent.changes, intent.result)
        assert result == i.to_bytes(2, "big")
        if i in (127, n//2, n-2):
            print("P43 checking interruption", n, i+1)
            consume = replay.flow.inbox.consume
            def interrupt(*args):
                assert consume(*args)
                raise InterruptedError("lost inbox reply")
            with patch.object(replay.flow.inbox, "consume", interrupt):
                fails(InterruptedError, lambda: replay.step(2500))
            p, old, dest = group()
            replay = Replay(p, dest)
            print("P43 reopening", n, i+1)
            state = replay.status()
            assert state["delivered"] == i and state["events"][eid.hex()] == "confirmable"
            assert score(dest) == str(amounts[i]).encode()
            wait(lambda: replay.flow.box.state(key).owner is None)
            with patch.object(replay.flow.inbox, "consume", side_effect=AssertionError("double credit")):
                assert replay.step()["delivered"] == i+1
            print("P43 cut", n, i+1, eid.hex(), amounts[i], "confirmable delivered")
        else:
            _append(replay.flow.queue, row, binding=replay.registration)
            assert replay.flow.deliver(key, 60000, changes=changes, result=result)
        assert score(dest) == str(amounts[i]).encode()
        digest.update(f"{i} {eid.hex()} {amounts[i]} {result.hex()}\n".encode())
        if (i+1) % 128 == 0:
            print("P43 page", n, (i+1)//128, amounts[i], digest.hexdigest())
    p, old, dest = group()
    replay = Replay(p, dest)
    print("P43 reconciling", n)
    last = dest.current()
    final = replay.status()
    assert final["delivered"] == n and final["next"] is None
    assert replay.batch() == final and dest.current() == last
    assert before == (p.current(), old.current())
    proof = Evidence(dest)
    assert list(proof.accepted) == [entry[1] for entry in entries.values()]
    assert list(proof.accepted.values()) == [entry[2] for entry in entries.values()]
    assert score(dest) == score(old) == str(amounts[-1]).encode()
    assert set(Dynamic(p).pending()) == set(entries)
    print("P43 rebuilt", n, amounts[-1], digest.hexdigest())
    archives(root, p, n)


if __name__ == "__main__":
    for count in (4096, 8192, 16384):
        with (TemporaryDirectory() as tmp, tikv() as pd,
              valkey(f"pd_endpoints={pd}", "timeout_ms=30000") as port, Client(port) as peer):
            peer.conn.settimeout(40)
            exercise(Path(tmp), peer, count)
