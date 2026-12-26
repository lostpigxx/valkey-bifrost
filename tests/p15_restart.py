"""Production module. Restart TiKV and Valkey with a pending local acknowledgement."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import crash
from module import Client as Raw, valkey
from p14_client import Client, Unresolved, fails
from p15_queue import JOB, NAME, LostLease, Queue
from regions import split
from stack import restartable_tikv, wait


class BeforeJournalCommit(Client):
    def _finish(self, ticket, value=None, error=None):
        assert value == 1 and ticket.label == b"ack" and error is None
        # The process received the actual commit response but exited before
        # storing it. A fresh client sees only the earlier pending record.
        raise Unresolved(ticket, "interrupted before SQLite update")


def restart(journal):
    with restartable_tikv() as (pd, start):
        with valkey(f"pd_endpoints={pd}", "cache_entries=32", "timeout_ms=3000") as p, Raw(p) as c:
            with start() as kv:
                separated = split(pd)
                client = Client(journal, port=p)
                q = Queue(client, NAME)
                k = q.prefix+b"audit"
                assert c("BR.HSET", k, JOB, b"", b"", JOB) == 2
                assert q.enqueue(JOB, JOB) and q.enqueue(b"live", b"work")
                old = q.claim(b"live", 300000)
                current = q.renew(old, 900000)
                finishing = q.claim(JOB, 900000)
                interrupted = Queue(BeforeJournalCommit(journal, port=p), NAME)
                ticket = fails(Unresolved, lambda: interrupted.ack(finishing, JOB)).ticket
                assert client.pending() == [ticket]
                projection = client.read("BR.HMGETV", k, JOB, b"", b"missing")
                assert projection[0] == [b"", JOB, None]
                keys = (k, *q._keys(b"live"), *q._keys(JOB))
                before = client.read("BR.MVERSION", *keys)
                assert 300000 < before[2][2] <= 900000
                done = q._keys(JOB)[3]
                assert c("BR.GET", done) == c("BR.GET", done) == JOB
                assert c.stats()["bifrost_cache_hits"] > 0
                crash(kv)
            assert c("BR.GET", done).startswith("-ERR storage")
            assert c("BR.MVERSION", *keys).startswith("-ERR storage")
            fails(Unresolved, lambda: client.resolve(ticket.id))
            assert client.pending() == [ticket]
        with start(), valkey(f"pd_endpoints={pd}") as p, Raw(p) as raw:
            wait(lambda: raw("BR.GET", done) == JOB)
            fresh = Client(journal, port=p)
            q = Queue(fresh, NAME)
            after = fresh.read("BR.MVERSION", *keys)
            assert [r[:2] for r in before] == [r[:2] for r in after]
            assert 0 < after[2][2] < before[2][2]
            assert fresh.read("BR.HMGETV", k, JOB, b"", b"missing") == projection
            assert fresh.resolve(ticket.id).applied and fresh.pending() == []
            assert q.state(JOB).result == JOB and not q.enqueue(JOB, b"again")
            fails(LostLease, lambda: q.ack(old))
            assert q.ack(current, b"continued").applied
            assert q.state(b"live").result == b"continued"
            assert fresh.write("BR.HCAS", k, projection[1], JOB, b"checked").applied
            assert separated()
    print("Release restart preserved versions, projections, expiry, lease ownership and ACK journal")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p15-restart-") as folder:
        restart(Path(folder)/"client.db")
