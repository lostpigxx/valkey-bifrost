"""Crash disposable writers at actual TiKV transaction boundaries."""
from contextlib import ExitStack
import time

from gate import blocked, crash, slot
from module import Client, valkey
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

BEFORE = ("locked", "staged", "prewritten")
AFTER = ("lost_ack", "primary", "partial")


def inject(pd, point, command, expected, *options):
    with blocked(pd, point, command, *options) as (gate, proc, c):
        if point == "lost_ack":
            gate.resume()
            reply = c.read()
            assert reply.startswith("-UNKNOWN"), reply
            stats = c.stats()
            assert stats["bifrost_commit_unconfirmed"] == stats["bifrost_txn_commit_calls"] == 1
        elif point == "partial":
            # Primary is confirmed, exactly one secondary committed, others pending.
            assert c.read() == expected
        crash(proc)


def prepare(pd, c, tag, point, pair):
    x, y = "{" + tag + "}x", "{" + tag + "}y"
    rid = token(300000)
    assert c("BR.MSET", x, 40, y, 40) == "OK"
    assert c("BR.PEXPIRE", x, 300000) == 1
    assert c("BR.GET", x) == c("BR.GET", y) == b"40"
    command = ("BR.MSET", x, 42, y, 42) if pair else ("BR.INCRBY", x, 2, "ID", rid)
    inject(pd, point, command, "OK" if pair else 42)

    def verify(fresh):
        committed = point not in BEFORE
        values = [b"42" if committed else b"40", b"42" if committed and pair else b"40"]
        for reader in (c, fresh):
            assert reader("BR.MGET", x, y) == values, (point, tag)
            assert [reader("BR.GET", k) for k in (x, y)] == values
            ttl = reader("BR.PTTL", x)
            if committed and pair:
                assert ttl == -1
            else:
                assert 0 < ttl <= 300000
            assert reader("BR.RESULT", x, rid) == (42 if committed and not pair else None)
        if committed and not pair:
            assert fresh(*command) == 42
            assert fresh("BR.INCRBY", x, 3, "ID", rid).startswith("-IDCONFLICT")
        revision = 3 + (len(values) if pair else 1) * committed
        assert ctl(pd, slot(tag)) == f"slot={slot(tag)} owner=1 epoch=1 revision={revision}"
        # A different operation, never resubmit an unconfirmed increment.
        assert fresh("BR.INCRBY", x, 10) == int(values[0]) + 10
        assert c("BR.GET", x) == str(int(values[0])+10).encode()
        print(tag, point, "MSET" if pair else "ID", values, revision, flush=True)
    return verify


def check(pd, prepare=prepare, prefix="p4"):
    with ExitStack() as stack:
        def client(cache):
            port = stack.enter_context(valkey(f"pd_endpoints={pd}", f"cache_entries={cache}"))
            return stack.enter_context(Client(port))

        warm, fresh = client(64), client(0)
        prepare(pd, warm, prefix+"single", "one_pc", False)(fresh)
        separated = split(pd)
        tags = [f"{prefix}c{i}" for i in range(12)]
        assert len(set(map(slot, tags))) == len(tags)
        pending = []
        for i, point in enumerate(BEFORE + AFTER):
            for pair in (False, True):
                verify = prepare(pd, warm, tags[2*i+pair], point, pair)
                if point in BEFORE:
                    pending.append(verify)
                    deadline = time.monotonic() + 21
                else:
                    verify(fresh)
        # Old pessimistic locks have a 20s TTL. No writes are retried.
        time.sleep(max(0, deadline - time.monotonic()))
        for verify in pending:
            verify(fresh)
        assert separated()


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
