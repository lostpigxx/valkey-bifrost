"""One real 130-event history. Register, interrupt, reopen and cross the 128 boundary."""
from contextlib import ExitStack
from copy import deepcopy
from unittest.mock import patch

from module import Client as Raw
from p21_stream import routes, fixture, answer, inspect, resolve, Unresolved, fails, Isolated
from p21_independent import score, publish, Adjust, SetValue, Event
from p25_operations import Dynamic, ProtectedQueue
from bifrost_replay import plan, create, Replay, resume
from bifrost_evidence import Evidence
from stack import wait


def exercise(root, ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        def open_routes(provision):
            return routes(root, [], peers=peers, tag=b"history31", provision=provision,
                          queue_type=ProtectedQueue)
        p, old, dest = open_routes(True)
        stream = Dynamic.enroll(p, [old])
        events = []
        for i in range(65):
            job = bytes([i, 0, 255])
            pair = [Event(b"paid", job), Event(b"bill", job)]
            events.extend([publish(stream, job, events=pair), stream.queue.outbox.event_id(job, 1)])
        member = stream.subscribe(old)
        order = [*events[2:], events[1], events[0]]
        for i, eid in enumerate(order):
            change = SetValue(b"score", b"5") if i == 127 else Adjust(b"score", 10)
            assert member.deliver(eid, 120000, changes=[change], result=i.to_bytes(2, "big"))
            if (i+1) % 32 == 0:
                print("P31 original credits", i+1)
        assert score(old) == b"25"
        before = p.current(), old.current()
        assert set(stream.pending()) == set(events)
        proposal = plan(p, dest, old=old)
        selection = proposal["manifest"]
        assert selection[0] == "R31" and [bytes.fromhex(r[0]) for r in selection[4]] == order
        code = proposal["approval"]
        attempts = []
        def lose_page(send, frame):
            result = send(frame)
            if frame[0] == b"BR.APPLYV":
                attempts.append(frame[-1])
                if len(attempts) == 2:
                    raise OSError("lost first page")
            return result
        with answer(dest.sites[0].queue.client, lose_page):
            ticket = fails(Unresolved, lambda: create(p, dest, code, old=old)).ticket
        assert ticket.id == attempts[-1]
        diagnosis = inspect(dest)
        assert diagnosis.outcome == "committed" and diagnosis.receipt == "applied"
        print("P31 page", ticket.id.hex(), diagnosis.outcome)
        resolve(dest, diagnosis)
        p, old, dest = open_routes(False)
        partial = dest.current()
        fails(Isolated, lambda: Replay(p, dest))
        for mode in ("omit", "repeat", "swap"):
            changed = deepcopy(proposal)
            rows = changed["manifest"][4]
            if mode == "omit":
                del rows[127]
            elif mode == "repeat":
                rows[128] = rows[127]
            else:
                rows[127], rows[128] = rows[128], rows[127]
            fails(Isolated, lambda: resume(p, dest, changed, code))
        assert partial == dest.current() and score(dest) is None
        replay = resume(p, dest, proposal, code)
        assert replay.status()["batches"] == [128, 2]
        first = replay.batch()
        assert first["delivered"] == 128 and first["next"] == order[128].hex()
        assert score(dest) == b"5"
        print("P31 sealed first batch", first["delivered"], first["next"])
        p, old, dest = open_routes(False)
        replay = Replay(p, dest)
        consume = replay.flow.inbox.consume
        def stop(*args):
            assert consume(*args)
            raise InterruptedError("after first credit of second batch")
        with patch.object(replay.flow.inbox, "consume", stop):
            fails(InterruptedError, lambda: replay.step(3000))
        assert score(dest) == b"15"
        p, old, dest = open_routes(False)
        replay = Replay(p, dest)
        report, entries = replay._check()
        assert report["events"][order[128].hex()] == "confirmable"
        wait(lambda: replay.flow.box.state(entries[order[128]][1]).owner is None)
        with patch.object(replay.flow.inbox, "consume", side_effect=AssertionError("double credit")):
            assert replay.step()["next"] == order[129].hex()
        result = Replay(p, dest).batch()
        assert result["next"] is None and result["delivered"] == 130
        assert list(result["events"]) == [e.hex() for e in order]
        assert [v.result for v in Evidence(dest).accepted.values()] == [
            i.to_bytes(2, "big") for i in range(130)]
        final = dest.current()
        assert Replay(p, dest).batch() == result and dest.current() == final
        assert score(old) == score(dest) == b"25" and (p.current(), old.current()) == before
        assert set(Dynamic(p).pending()) == set(events)
        print("P31 130 TiKV originals in acceptance order, SQLite 5 -> 15 -> 25, no replay")


if __name__ == "__main__":
    fixture(exercise, memory=False)
