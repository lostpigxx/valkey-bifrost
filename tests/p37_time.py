"""Skew only SDK tickets. Preserve PD time, real TTL and lock expiry."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import time

from gate import blocked, crash
from module import Client as Raw, valkey
from p4_quorum import stopped
from p14_client import Unresolved, ServerError, fails
from p15_queue import Queue, LostLease
from p16_history import Session, Capture, capture
from receipts import token
from regions import split
from restore import ctl
from stack import restartable_tikv, wait


def skew(root, peer):
    client = Session(root/"journal", peer)
    name = b"{demo}skew"
    version = peer("BR.GETV", name)[1]
    for offset, failure in ((-25, Unresolved), (25, ServerError)):
        sdk_clock = SimpleNamespace(time_ns=lambda: time.time_ns()+offset*3600*10**9)
        with patch("bifrost.time", sdk_clock):
            error = fails(failure, lambda: client.write("BR.CAS", name, version, b"skew"))
        if offset < 0:
            assert "IDEXPIRED" in str(error)
            fails(Unresolved, lambda: client.resolve(error.ticket.id, refresh=True))
        assert peer("BR.GETV", name) == [None, version]
    assert len(client.pending()) == 1
    result = client.write("BR.CAS", name, version, b"fresh", retention_ms=1200)
    assert result.applied
    rid = result.ticket.id
    assert peer("BR.RESULT", name, rid, "WITHSTATUS") == [b"COMMITTED", 1]
    q = Queue(client, b"clock")
    job = b"lease"
    assert q.enqueue(job, b"same")
    prior = q.claim(job, 500)
    held = Queue(Capture(root/"held", peer), q.name)
    frame = capture(lambda: held.ack(prior, b"obsolete"))
    ticket, = held.client.pending()
    assert ticket.id == frame[-1]
    assert peer("BR.RESULT", ticket.key, ticket.id, "WITHSTATUS") == [b"MISSING", None]
    wait(lambda: q.state(job).lease is None)
    current = q.claim(job, 60000)
    assert current.attempt == 2 and current.owner != prior.owner
    assert peer(*frame) == 0
    assert held.client.resolve(ticket.id, refresh=True).applied is False
    fails(LostLease, lambda: q.renew(prior, 60000))
    assert q.ack(current, b"accepted").applied and q.state(job).result == b"accepted"
    wait(lambda: str(peer("BR.RESULT", name, rid, "WITHSTATUS")).startswith("-IDEXPIRED"))
    fails(Unresolved, lambda: client.resolve(rid, refresh=True))
    assert peer("BR.GET", name) == b"fresh"
    print("P37 clock", rid.hex(), "COMMITTED expired", ticket.id.hex(), "MISSING conflict lease 2")


def exercise(root, pd, start):
    with ExitStack() as stack:
        engine = stack.enter_context(ExitStack())
        tikv = engine.enter_context(start())
        split(pd)
        port = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=64"))
        old = stack.enter_context(Raw(port))
        skew(root, old)
        ids = {point: token(3600000)+point.encode() for point in ("staged", "prewritten", "primary")}
        def key(point):
            return b"{"+point.encode()+b"}state"
        for point in ids:
            assert old("BR.SET", key(point), 40) == "OK"
        assert old("BR.SET", "{demo}expire", b"temp", "PX", 4000) == "OK"
        assert old("BR.GET", "{demo}expire") == b"temp"
        children = {}
        for point, rid in ids.items():
            command = ("BR.INCRBY", key(point), 2, "ID", rid)
            children[point] = stack.enter_context(blocked(pd, point, command, timeout=110000))
        gate, stale, socket = children["staged"]
        with stopped([stale]):
            crash(tikv)
            for point in ("prewritten", "primary"):
                crash(children[point][1])
            engine.close()
            stack.enter_context(start())
            # Allow the 20 s abandoned lock lifetime to elapse on real clocks.
            time.sleep(21)
            peer = stack.enter_context(Raw(stack.enter_context(valkey(f"pd_endpoints={pd}"))))
            peer.conn.settimeout(30)
            for point, rid in ids.items():
                committed = point == "primary"
                receipt = peer("BR.RESULT", key(point), rid, "WITHSTATUS")
                assert receipt == ([b"COMMITTED", 42] if committed else [b"MISSING", None])
                assert peer("BR.GET", key(point)) == (b"42" if committed else b"40")
            assert peer("BR.INCRBY", key("staged"), 9) == 49
            assert peer("BR.GET", "{demo}expire") is None
            assert "owner=2 epoch=2" in ctl(pd, 903, 1, 1, 2)
            gate.resume()
        reply = socket.read()
        assert reply.startswith(("-UNKNOWN", "-ERR")), reply
        assert old("BR.GET", "{demo}expire").startswith("-FENCED")
        for point, value in (("staged", 49), ("prewritten", 40), ("primary", 42)):
            assert peer("BR.GET", key(point)) == str(value).encode()
            status = peer("BR.RESULT", key(point), ids[point], "WITHSTATUS")
            assert status == ([b"COMMITTED", 42] if point == "primary" else [b"MISSING", None])
            print("P37 restart", point, ids[point].hex(), status[0].decode(), value)
        print("P37 stale writer rejected", reply.split()[0], "expired TTL, old epoch fenced")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, restartable_tikv() as (pd, start):
        exercise(Path(tmp), pd, start)
