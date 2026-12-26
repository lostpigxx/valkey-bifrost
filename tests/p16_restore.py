"""Read-only reconciliation across a handoff, an older archive and a full restore."""
from binascii import crc_hqx
from pathlib import Path
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p14_client import Client, Unresolved, fails
from p15_queue import Queue, JOB, NAME, LostLease
from p16_sdk import unknown
from p16_business import values
from bifrost_queue import InvalidState
from bifrost_business import Event, Adjust
from regions import split
from restore import ctl
from stack import tikv


def drill(folder):
    db, early, late = [folder/k for k in ("journal", "before", "after")]
    op = b"first"
    events = [Event(b"created", data) for data in (b"", JOB, b"pending")]
    with tikv() as pd:
        boundary = split(pd)
        with valkey(f"pd_endpoints={pd}") as p:
            q = Queue(Client(db, port=p), NAME)
            slot = crc_hqx(q.prefix[1:-2], 0) % 16384
            assert q.enqueue(JOB, b"record")
            q.complete(q.claim(JOB, 600000), operation_id=op, result=JOB, events=events)
            delivered, leased, ready = [q.outbox.event_id(op, i) for i in range(3)]
            assert q.outbox.ack(q.outbox.claim(delivered, 900000)).applied
            dispatch = unknown(pd, db, lambda v: v.outbox.claim(leased, 900000))
            delivery = q.outbox.recover(leased, dispatch)
            assert q.enqueue(b"live", b"data")
            issued = unknown(pd, db, lambda v: v.claim(b"live", 900000))
            lease = q.recover_claim(b"live", issued)
            assert q.audit(op)[1] == ("delivered", "leased", "pending")
            ctl("export", pd, early)
            assert q.enqueue(b"second", b"data")
            h = q.claim(b"second", 900000)
            done = unknown(pd, db, lambda v: v.complete(
                h, operation_id=b"late", changes=[Adjust(b"balance", 10)], result=b"ok"))
            assert q.recover_complete(done).result == b"ok"
            ctl("export", pd, late)
            assert all(f.read_bytes().startswith(b"BFRST008") for f in (early, late))
            ctl(pd, slot, 1, 1, 7)
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as p:
            moved = Queue(Client(db, port=p), NAME)
            fails(LostLease, lambda: moved.recover_claim(b"live", issued))
            fails(LostLease, lambda: moved.outbox.recover(leased, dispatch))
            assert moved.recover_complete(done).operation_id == b"late"
        assert boundary()
    for archive in (early, late):
        with tikv() as pd:
            boundary = split(pd)
            ctl("import", pd, archive)
            with valkey(f"pd_endpoints={pd}") as p, Raw(p) as raw:
                q = Queue(Client(db, port=p), NAME)
                assert q.audit(op)[1] == ("delivered", "leased", "pending")
                assert q.state(b"live").lease == lease.owner
                assert q.outbox.state(leased).owner == delivery.owner
                fails(LostLease, lambda: q.recover_claim(b"live", issued))
                fails(LostLease, lambda: q.outbox.recover(leased, dispatch))
                fails(LostLease, lambda: q.ack(lease))
                fails(LostLease, lambda: q.outbox.ack(delivery))
                assert q.client.resolve(done.id).applied
                if archive == early:
                    assert q.audit(b"late") is None and values(q, b"balance") == [None]
                    assert fails(Unresolved, lambda: q.recover_complete(done)).reason == "MISSING"
                else:
                    assert q.audit(b"late")[0] == q.recover_complete(done)
                    assert values(q, b"balance") == [b"10"]
                ctl("verify", pd, archive)
                assert q.outbox.claim(leased, 300000) is None
                assert q.outbox.ack(q.outbox.claim(ready, 300000)).applied
                assert q.audit(op)[1] == ("delivered", "leased", "delivered")
                assert raw("BR.DEL", ready) == 1
                fails(InvalidState, lambda: q.audit(op))
            assert boundary()
    print("Handoff, historical vs live outcomes, old/full restore and inconsistent event detection passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p16-restore-") as tmp:
        drill(Path(tmp))
