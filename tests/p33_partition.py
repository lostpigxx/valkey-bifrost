"""Check ambiguous commit, Raft majority recovery and stale gateways after handoff."""
from contextlib import contextmanager, ExitStack

from gate import crash
from module import Client as Raw, valkey
from p4_quorum import stopped, interrupt, leader
from receipts import token
from regions import split
from replicas import business, cluster, replicated
from restore import ctl
from stack import wait


@contextmanager
def voters():
    with cluster() as (pd, api, nodes):
        wait(lambda: replicated(business(api), nodes), timeout=100)
        separated = split(pd, replicas=3)
        wait(lambda: separated() and len(business(api)) == 2
             and replicated(business(api), nodes), timeout=90)
        yield pd, api, nodes
        assert separated()
        wait(lambda: replicated(business(api), nodes), timeout=100)


def frontend(stack, pd, *options):
    port = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=64",
                                     "timeout_ms=3000", *options))
    peer = stack.enter_context(Raw(port))
    peer.conn.settimeout(12)
    return peer


def counter_failure(stack, group, warm):
    pd, api, nodes = group
    key, rid = b"{demo}ledger", token(3600000)
    assert warm("BR.SET", key, 40) == "OK"
    assert warm("BR.GET", key) == warm("BR.GET", key) == b"40"
    cmd = ("BR.INCRBY", key, 2, "ID", rid)
    _, reply = interrupt(pd, api, nodes, warm, True, cmd, ("BR.GET", key), 42)
    assert reply.startswith("-UNKNOWN")
    fresh = frontend(stack, pd)
    receipt = fresh("BR.RESULT", key, rid, "WITHSTATUS")
    assert receipt in ([b"MISSING", None], [b"COMMITTED", 42]), receipt
    # Check both materialized data and slot revision independently. Never resend cmd.
    value = int(fresh("BR.GET", key))
    assert value in (40, 42) and (value == 42) == (receipt[0] == b"COMMITTED")
    assert warm("BR.GET", key) == str(value).encode()
    assert ctl(pd, 903) == f"slot=903 owner=1 epoch=1 revision={1+int(value == 42)}"
    print("P33 original", rid.hex(), "UNKNOWN", receipt[0].decode(), "observed", value)

    # The old gateway dies with a hot cache. Reopen that port under the old
    # configuration after moving the slot with only a surviving majority.
    old_port, proc = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32",
                                                with_process=True))
    with Raw(old_port) as old:
        assert old("BR.GET", key) == str(value).encode()
    crash(proc)
    isolated = leader(api)
    with stopped([nodes[isolated]]):
        wait(lambda: all(r.get("leader", {}).get("store_id") in set(nodes)-{isolated}
                         for r in business(api)), timeout=90)
        assert "owner=2 epoch=2" in ctl(pd, 903, 1, 1, 2)
        current = frontend(stack, pd, "owner=2", "epoch=2")
        rid2 = token(3600000)
        assert current("BR.INCRBY", key, 7, "ID", rid2) == value+7
    wait(lambda: replicated(business(api), nodes), timeout=90)
    restarted = stack.enter_context(valkey(f"pd_endpoints={pd}", port=old_port))
    for stale in (warm, stack.enter_context(Raw(restarted))):
        for request in (("BR.GET", key), ("BR.INCRBY", key, 1), ("BR.RESULT", key, rid)):
            assert stale(*request).startswith("-FENCED")
    assert current("BR.RESULT", key, rid, "WITHSTATUS") == receipt
    assert current("BR.RESULT", key, rid2, "WITHSTATUS") == [b"COMMITTED", value+7]
    assert current("BR.GET", key) == str(value+7).encode()
    print("P33 new owner", rid2.hex(), "COMMITTED", value+7, "old voter and gateways fenced")


if __name__ == "__main__":
    with voters() as data, ExitStack() as stack:
        counter_failure(stack, data, frontend(stack, data[0]))
