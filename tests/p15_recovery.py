"""Queue correctness through process loss, unknown commits, fencing and restore."""
from binascii import crc_hqx
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys
import time

from gate import Gate, crash
from module import Client as Raw, valkey
from p14_client import Client, SDK, ServerError, Unresolved, fails
from p15_queue import JOB, NAME, LostLease, Queue
from regions import split
from restore import ctl
from stack import tikv, wait


def peer(tmp, port):
    return Queue(Client(tmp/"journal", port=port, timeout=35), NAME)


def lose_ack(pd, tmp, fn):
    with TemporaryDirectory(prefix="p15-lost-") as folder:
        g = Gate(folder, "lost_ack")
        g.resume()
        with valkey(f"pd_endpoints={pd}", env=g.env) as p:
            lost = fails(Unresolved, lambda: fn(peer(tmp, p)))
            assert str(lost.reason).startswith("UNKNOWN"), lost
            return lost.ticket


def caller_crash(tmp, q, port):
    assert q.enqueue(b"crash", JOB, limit=2)
    marker = tmp/"claimed"
    script = """import sys, time
from bifrost import Client
from bifrost_queue import Queue
from pathlib import Path
c = Client(sys.argv[1], port=int(sys.argv[2]))
h = Queue(c, bytes.fromhex(sys.argv[3])).claim(b'crash', 3500)
assert h.attempt == 1
Path(sys.argv[4]).write_bytes(h.owner)
time.sleep(90)
"""
    with subprocess.Popen([sys.executable, "-c", script, tmp/"worker", str(port),
                           NAME.hex(), marker], cwd=SDK) as worker:
        try:
            wait(marker.exists, worker)
            assert q.state(b"crash").lease == marker.read_bytes()
        finally:
            if worker.poll() is None:
                crash(worker)
    wait(lambda: q.state(b"crash").lease is None)
    new = q.claim(b"crash", 900000)
    assert new.payload == JOB and new.owner != marker.read_bytes() and new.attempt == 2
    assert q.ack(new, b"done").applied
    print("Worker killed after claim, lease expired and successor completed")


def delayed(pd, tmp, q):
    assert q.enqueue(b"late", b"work")
    directory = tmp/"delay"
    directory.mkdir()
    gate = Gate(directory, "locking")
    with valkey(f"pd_endpoints={pd}", "timeout_ms=30000", env=gate.env,
                with_process=True) as (port, proc), ThreadPoolExecutor(1) as pool:
        old = q.claim(b"late", 3000)
        pending = pool.submit(peer(tmp, port).ack, old, b"wrong")
        try:
            gate.reached(proc)
            assert q.state(b"late").lease == old.owner
            wait(lambda: q.state(b"late").lease is None)
            fresh = q.claim(b"late", 900000)
        finally:
            gate.resume()
        fails(LostLease, pending.result)
        assert q.state(b"late").lease == fresh.owner
        q.ack(fresh, b"right")
        assert q.state(b"late").result == b"right"
        print("Delayed old ACK could not remove the successor lease")


def prewritten(pd, tmp, q):
    assert q.enqueue(b"pending", b"data")
    h = q.claim(b"pending", 600000)
    directory = tmp/"prewritten"
    directory.mkdir()
    gate = Gate(directory, "prewritten")
    with valkey(f"pd_endpoints={pd}", "timeout_ms=30000", env=gate.env,
                with_process=True) as (p, proc), ThreadPoolExecutor(1) as pool:
        pending = pool.submit(peer(tmp, p).ack, h, b"maybe")
        gate.reached(proc)
        crash(proc)
        ticket = fails(Unresolved, pending.result).ticket
        assert ticket.label == b"ack"
    return h, ticket, time.monotonic()+21


def drill(tmp):
    backup = tmp/"queue.bf"
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as port:
            q = peer(tmp, port)
            slot = crc_hqx(q.prefix[1:-2], 0) % 16384
            assert q.enqueue(JOB, b"payload", limit=2)
            t = lose_ack(pd, tmp, lambda other: other.claim(JOB, 900000))
            assert q.client.pending() == [t]
            h = q.recover_claim(JOB, t)
            assert h.owner == t.label[6:] and h.payload == b"payload"
            fails(ValueError, lambda: q.recover_claim(b"another", t))
            ack = lose_ack(pd, tmp, lambda other: other.ack(h, JOB))
            assert q.client.resolve(ack.id).applied and q.state(JOB).result == JOB
            fails(LostLease, lambda: q.recover_claim(JOB, t))
            assert not q.client.pending()
            caller_crash(tmp, q, port)
            delayed(pd, tmp, q)
            assert q.enqueue(b"dead", JOB, limit=1)
            assert q.nack(q.claim(b"dead", 900000)).applied
            assert q.enqueue(b"ready", b"")
            h, unknown, until = prewritten(pd, tmp, q)
            time.sleep(max(0, until-time.monotonic()))
            assert fails(Unresolved, lambda: q.client.resolve(unknown.id)).reason == "MISSING"
            state = q.state(h.job)
            assert state.result is None and state.payload == h.payload and state.lease == h.owner
            assert q.client.pending() == [unknown]
            ctl(pd, slot, 1, 1, 7)
            assert str(fails(ServerError, lambda: q.state(h.job))).startswith("FENCED")
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port:
            q = peer(tmp, port)
            fails(LostLease, lambda: q.ack(h))
            assert q.state(JOB).result == JOB
            state = q.state(h.job)
            assert state.lease == h.owner and state.versions[1] != h.version
            assert "checked records=" in ctl(pd, slot, "check", 7, 2)
        ctl("export", pd, backup)
        assert separated()
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, backup)
        ctl("verify", pd, backup)
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Raw(port) as raw:
            q = peer(tmp, port)
            restored = q.state(h.job)
            assert restored.lease == h.owner and restored.versions[1] != state.versions[1]
            assert 0 < raw("BR.PTTL", q._keys(h.job)[1]) <= 600000
            assert raw("BR.RESULT", ack.key, ack.id, "WITHSTATUS") == [b"COMMITTED", 1]
            assert q.state(JOB).result == JOB and q.state(b"late").result == b"right"
            assert q.state(b"crash").result == b"done"
            assert q.state(b"ready").payload == b"" and q.state(b"dead").dead == JOB
            assert sorted(q.ids(page_size=1)) == [b"pending", b"ready"]
            assert list(q.ids(dead=True)) == [b"dead"]
            assert q.claim(h.job, 900000) is None
            assert fails(Unresolved, lambda: q.client.resolve(unknown.id)).reason == "MISSING"
            assert q.client.pending() == [unknown]
            ctl("verify", pd, backup)
            assert q.redrive(b"dead") and q.ack(q.claim(b"dead", 900000), JOB).applied
            assert q.ack(q.claim(b"ready", 900000)).applied
            assert "checked records=" in ctl(pd, slot, "check", 7, 2)
        assert separated()
    print("Lost claim/ACK, prewrite crash, handoff, four queue states and restored TTL passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p15-dr-") as tmp:
        drill(Path(tmp))
