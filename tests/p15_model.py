"""Compare public queue actions with an independent pending/held/dead/done model."""
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p14_client import Client, fails
from p15_queue import LostLease, Queue
from regions import split
from stack import tikv


def model(tmp, port, seed=1515, steps=1000):
    rng = Random(seed)
    q = Queue(Client(tmp/"model.db", port=port), b"model")
    actions = set()
    old = []
    active = None
    job, status, attempt = b"", "done", 0
    with Raw(port) as raw:
        for i in range(steps):
            if status == "done" and (not job or rng.randrange(2)):
                job = i.to_bytes(4, "big")
                status = "absent"
            op = rng.choice({
                "absent": ["enqueue"],
                "ready": ["claim", "claim", "enqueue"],
                "held": ["renew", "claim", "ack", "nack", "nack", "enqueue"],
                "dead": ["redrive", "redrive", "enqueue", "claim"],
                "done": ["enqueue", "redrive", "claim"],
            }[status])
            actions.add((op, status))
            if op in ("enqueue", "redrive"):
                accepted = status == ("absent" if op == "enqueue" else "dead")
                if op == "enqueue":
                    assert q.enqueue(job, job, limit=2) == accepted
                else:
                    assert q.redrive(job, limit=2) == accepted
                if accepted:
                    status, attempt = "ready", 0
            elif op == "claim":
                lease = q.claim(job, 900000)
                if status == "ready":
                    attempt += 1
                    assert lease.payload == job and lease.attempt == attempt
                    active, status = lease, "held"
                else:
                    assert lease is None
            else:
                old.append(active)
                if op == "renew":
                    active = q.renew(active, 900000)
                elif op == "ack":
                    assert q.ack(active, b"ok").applied
                    active, status = None, "done"
                else:
                    assert q.nack(active).applied
                    active, status = None, "dead" if attempt == 2 else "ready"
            if old and rng.randrange(5) == 0:
                stale = rng.choice(old)
                fails(LostLease, lambda: q.ack(stale, b"wrong"))
            prefix = b"{bfq:6d6f64656c}:"
            keys = [prefix+kind+b":"+job.hex().encode()
                    for kind in (b"job", b"lease", b"count", b"done", b"dead")]
            live = status in ("ready", "held")
            expect = [job if live else None, active.owner if active else None,
                      f"{attempt}/2".encode() if live else None,
                      b"ok" if status == "done" else None, job if status == "dead" else None]
            assert raw("BR.MGET", *keys) == expect, (seed, i, status, op)
        assert len(actions) == 14, actions
        assert not q.client.pending()
    print("Queue model seed", seed, "steps", steps, "state/action combinations", len(actions))


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-model-") as tmp, valkey("backend=memory") as port:
        model(Path(tmp), port)
    with TemporaryDirectory(prefix="bifrost-model-") as tmp, tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as port:
            model(Path(tmp), port)
        assert separated()
