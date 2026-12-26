"""A historical grant cannot acquire the version produced by a later grant."""
from pathlib import Path
from tempfile import TemporaryDirectory
from module import valkey
from p14_client import Client, Unresolved, fails
from p15_queue import Queue, JOB, NAME, LostLease
from regions import split
from stack import tikv


class Interrupted(Client):
    def _finish(self, ticket, value=None, error=None, **kwargs):
        assert ticket.label.startswith(b"claim:") and value[0] == 1 and error is None
        raise Unresolved(ticket, "stopped before journal update")


def check(path, port):
    q = Queue(Client(path, port=port), NAME)
    assert q.enqueue(JOB, b"work")
    stopped = Queue(Interrupted(path, port=port), NAME)
    ticket = fails(Unresolved, lambda: stopped.claim(JOB, 600000)).ticket
    old = q.recover_claim(JOB, ticket)
    current = q.renew(old, 900000)
    fails(LostLease, lambda: q.ack(old))
    fails(LostLease, lambda: q.recover_claim(JOB, ticket))
    assert current.owner != old.owner
    assert q.client.resolve(ticket.id).versions[0] == old.version
    assert Client(path, port=1).resolve(ticket.id).versions[0] == old.version
    assert q.ack(current, b"saved").applied and q.state(JOB).result == b"saved"
    print("Historical claim cannot recover a later lease")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p16-") as tmp:
        with valkey("backend=memory") as port:
            check(Path(tmp)/"memory", port)
        with tikv() as pd:
            boundary = split(pd)
            with valkey(f"pd_endpoints={pd}") as port:
                check(Path(tmp)/"tikv", port)
            assert boundary()
