"""Independent order/inventory/loyalty/event model. Verify the raw strings after every step."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import json

from module import Client as Raw, valkey
from p14_client import Client, ServerError, fails
from p15_queue import Queue, LostLease
from bifrost_business import Adjust, SetValue, Event, ConditionFailed, OperationConflict
from p10_model import assert_boundary
from regions import split
from stack import tikv

STEPS = 6250
SEEDS = (16001, 16002, 16003, 16004)


class Session(Client):
    """Hold one test connection per stream to avoid exhausting ephemeral ports."""
    def __init__(self, path, peer):
        super().__init__(path)
        self.peer = peer

    def _request(self, parts):
        result = self.peer(*parts)
        if isinstance(result, str) and result.startswith("-"):
            raise ServerError(result[1:])
        return result


def model(path, port, seed):
    rng = Random(seed)
    name = f"store-{seed}".encode()
    prefix = b"{bfq:"+name.hex().encode()+b"}:"
    account = [prefix+b"data:"+k.hex().encode() for k in (b"stock", b"credits", b"notified")]
    stock, credits, sent = 25000, 0, 0
    job = old = delivery = None
    step = 0
    with Raw(port) as raw, Raw(port) as peer:
        q = Queue(Session(path/str(seed), peer), name)
        assert raw("BR.MSET", account[0], stock, account[1], 0, account[2], 0) == "OK"
        for i in range(STEPS):
            if job is None:
                step += 1
                job = step.to_bytes(4, "big")
                op = job+b"\xff"
                quantity = rng.randint(1, 6)
                reward = rng.randint(1, 80)
                result = bytes(rng.randrange(5))
                order = b"order:"+job
                change = [SetValue(order, b"paid", None), Adjust(b"stock", -quantity, minimum=0),
                          Adjust(b"credits", reward)]
                event = Event(b"paid", op)
                options = dict(operation_id=op, result=result, changes=change, events=[event])
                keys = [prefix+k+b":"+job.hex().encode() for k in
                        (b"job", b"lease", b"count", b"done", b"dead")]
                status = prefix+b"event:"+op.hex().encode()+b":0"
                keys.extend([prefix+b"op:"+op.hex().encode(), status,
                             prefix+b"delivery:"+op.hex().encode()+b":0",
                             prefix+b"data:"+order.hex().encode(), *account])
                h = delivery = old = None
                attempt = 0
                completed = consumed = False
                assert q.enqueue(job, op, limit=100)
            elif consumed:
                assert not q.enqueue(job, b"again")
                assert q.outbox.claim(status, 900000) is None
                assert q.complete(h, **options).job == job
            elif completed:
                if delivery is None:
                    delivery = q.outbox.claim(status, 900000)
                    assert delivery.event == event
                else:
                    choice = rng.randrange(7)
                    if choice == 0:
                        assert q.outbox.nack(delivery).applied
                        delivery = None
                    elif choice == 1:
                        prev = delivery
                        delivery = q.outbox.renew(delivery, 900000)
                        fails(LostLease, lambda: q.outbox.ack(prev))
                    elif choice == 2:
                        assert q.complete(h, **options).result == result
                    elif choice == 3:
                        fails(OperationConflict, lambda: q.complete(h, **{**options, "result": b"x"}))
                    else:
                        assert q.outbox.ack(delivery, changes=[Adjust(b"notified", 1)]).applied
                        sent += 1
                        consumed, delivery = True, None
            elif h is None:
                h = q.claim(job, 900000)
                attempt += 1
                assert h.payload == op and h.attempt == attempt
                if old is not None:
                    fails(LostLease, lambda: q.complete(old, **options))
            else:
                choice = rng.randrange(10)
                if choice == 0:
                    old, h = h, q.renew(h, 900000)
                    fails(LostLease, lambda: q.ack(old))
                elif choice == 1:
                    assert q.nack(h).applied
                    old, h = h, None
                elif choice == 2:
                    assert q.claim(job, 900000) is None
                elif choice == 3:
                    impossible = [change[0], change[2], Adjust(b"stock", -stock-1, minimum=0)]
                    fails(ConditionFailed, lambda: q.complete(h, **{**options, "changes": impossible}))
                else:
                    assert q.complete(h, **options).job == job
                    stock -= quantity
                    credits += reward
                    completed = True
            actual = raw("BR.MGET", *keys)
            marker = actual[5]
            if completed:
                record = json.loads(marker)
                assert record[1:4] == [op.hex(), job.hex(), result.hex()]
                assert record[5] == [[b"paid".hex(), op.hex()]]
            expected = [None if completed else op, h.owner if h and not completed else None,
                        None if completed else f"{attempt}/100".encode(), result if completed else None,
                        None, marker if completed else None,
                        b"delivered" if consumed else b"pending" if completed else None,
                        delivery.owner if delivery else None, b"paid" if completed else None,
                        str(stock).encode(), str(credits).encode(), str(sent).encode()]
            assert actual == expected and stock >= 0, (seed, i, step)
            if consumed and i+1 < STEPS:
                # Check a replay even if no previously held task remains.
                assert q.complete(h, **options).operation_id == op
                assert raw("BR.MGET", *keys) == expected
                if rng.randrange(3):
                    job = None
        assert not q.client.pending() and sent > 0
        print("Business model", seed, "steps", STEPS, "delivered", sent, "passed")


def run(tmp, ports):
    with ThreadPoolExecutor(len(SEEDS)) as pool:
        list(pool.map(lambda s: model(tmp, ports[s % len(ports)], s), SEEDS))


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p16-model-") as tmp, valkey("backend=memory") as port:
        run(Path(tmp), [port])
    with TemporaryDirectory(prefix="p16-model-") as tmp, tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}") as a, valkey(f"pd_endpoints={pd}", "cache_entries=32") as b:
            run(Path(tmp), [a, b])
        assert_boundary(pd)
    print("Business model total", 2*len(SEEDS)*STEPS, "steps passed")
