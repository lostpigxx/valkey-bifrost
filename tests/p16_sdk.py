"""Recovery never sends a second business mutation, even after a refresh fails."""
from pathlib import Path
from tempfile import TemporaryDirectory
from concurrent.futures import ThreadPoolExecutor
import sqlite3
import struct
import zlib

from gate import Gate
from module import valkey
from p14_client import Client, Unresolved, fails
from p15_queue import JOB, NAME, Queue, LostLease
from p16_business import values
from bifrost_business import Adjust, Event
from regions import split
from stack import tikv


def unknown(pd, db, action):
    with TemporaryDirectory(prefix="p16-lost-") as directory:
        gate = Gate(directory, "lost_ack")
        gate.resume()
        with valkey(f"pd_endpoints={pd}", env=gate.env) as port:
            exc = fails(Unresolved, lambda: action(Queue(Client(db, port=port), NAME)))
            assert str(exc.reason).startswith("UNKNOWN")
            return exc.ticket


def check(pd, port, path):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE writes(id BLOB PRIMARY KEY, key BLOB, command BLOB, "
                   "label BLOB, result INTEGER, error TEXT)")
        db.execute("INSERT INTO writes VALUES(?,?,?,?,?,NULL)", (b"legacy", JOB, b"BR.CAS", b"", 1))
    db.close()
    client = Client(path, port=port)
    assert client.resolve(b"legacy").versions == ()
    q = Queue(client, NAME)
    assert q.enqueue(JOB, b"work")
    grant = unknown(pd, path, lambda peer: peer.claim(JOB, 300000))
    h = q.recover_claim(JOB, grant)
    renewal = unknown(pd, path, lambda peer: peer.renew(h, 600000))
    renewed = q.recover_renew(JOB, renewal)
    assert renewed.owner != h.owner
    fails(LostLease, lambda: q.recover_claim(JOB, grant))
    fails(ValueError, lambda: q.recover_claim(JOB, renewal))
    op = b"invoice"
    term = unknown(pd, path, lambda peer: peer.complete(
        renewed, operation_id=op, changes=[Adjust(b"points", 100)],
        events=[Event(b"created", b"paid")], result=b"ok"))
    assert q.recover_complete(term) == q.lookup(op)
    fails(LostLease, lambda: q.recover_renew(JOB, renewal))
    eid = q.outbox.event_id(op, 0)
    delivery = unknown(pd, path, lambda peer: peer.outbox.claim(eid, 300000))
    first = q.outbox.recover(eid, delivery)
    refreshed = unknown(pd, path, lambda peer: peer.outbox.renew(first, 600000))
    second = q.outbox.recover(eid, refreshed)
    fails(LostLease, lambda: q.outbox.recover(eid, delivery))
    done = unknown(pd, path, lambda peer: peer.outbox.ack(second, changes=[Adjust(b"count", 1)]))
    assert client.pending() == [done]
    with ThreadPoolExecutor(6) as pool:
        results = list(pool.map(lambda _: Client(path, port=port).resolve(done.id, refresh=True), range(6)))
    assert results == [results[0]]*6 and results[0].applied
    assert values(q, b"points", b"count") == [b"100", b"1"]
    fails(LostLease, lambda: q.outbox.recover(eid, refreshed))
    assert not client.pending()
    print("Legacy journal, six lost replies and concurrent result recovery passed")


def malformed_versions(db):
    # CRC failure, wrong primary, duplicate and cross-incarnation replies must
    # leave the journal pending even when the number of tokens looks correct.
    def token(key, *, restore=0, rev=99, kind=1):
        body = b"V1"+struct.pack(">6QB", 11, restore, 2, 4, rev, 0, kind)+key
        return (body+zlib.crc32(body).to_bytes(4, "big")).hex().encode()

    a, b = token(b"a"), token(b"b")
    damaged = b"0"*len(b)
    bad_crc = b[:-1]+(b"0" if b[-1:] != b"0" else b"1")

    class Stub(Client):
        def _request(self, parts):
            if parts[0] == b"BR.APPLYV":
                return [1, self.answer]
            assert parts[0] == b"BR.RESULT"
            return [b"COMMITTED", [1, self.answer]]

    client = Stub(db)
    write = (b"a", token(b"a", rev=98), "SET", b"2")
    for bad in ([a, damaged], [a, bad_crc], [b, a], [a, a], [a, token(b"b", restore=1)],
                [a, token(b"b", kind=6)]):
        client.answer = bad
        exc = fails(Unresolved, lambda: client.applyv(write, (b"b", b, "CHECK")))
        assert client.pending() == [exc.ticket]
        fails(Unresolved, lambda: client.resolve(exc.ticket.id))
        assert client.pending() == [exc.ticket]
        client.answer = [a, b]
        assert client.resolve(exc.ticket.id).versions == (a, b) and not client.pending()
        assert Client(db).resolve(exc.ticket.id).versions == (a, b)
    with sqlite3.connect(db) as journal:
        journal.execute("UPDATE grants SET tokens=? WHERE id=?", (a+b"  "+b, exc.ticket.id))
    journal.close()
    fails(Unresolved, lambda: Client(db).resolve(exc.ticket.id))
    print("Six malformed replies stayed pending, damaged local version framing rejected")


def offline(db):
    calls = []

    class Drop(Client):
        def _request(self, parts):
            calls.append(parts[0])
            if parts[0] == b"BR.RESULT":
                return [b"MISSING", None] if parts[1] == b"a" else [b"COMMITTED", [1, []]]
            raise TimeoutError()

    client = Drop(db)
    for key in (b"a", b"b"):
        fails(Unresolved, lambda: client.applyv((key, b"token", "SET", b"v")))
    assert all(isinstance(v, Unresolved) for v in client.reconcile())
    assert len(client.pending()) == 2
    assert calls == [b"BR.APPLYV"]*2+[b"BR.RESULT"]*2


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p16-sdk-") as folder, tikv() as pd:
        offline(Path(folder)/"offline")
        malformed_versions(Path(folder)/"invalid")
        boundary = split(pd)
        with valkey(f"pd_endpoints={pd}") as port:
            check(pd, port, Path(folder)/"journal")
        assert boundary()
