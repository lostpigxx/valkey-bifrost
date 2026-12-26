"""Interrupt a routed primary Commit while its Rust RPC future is pending."""
from contextlib import contextmanager
import signal
import time

from gate import blocked, crash, slot
from module import Client, valkey
from receipts import token
from regions import BOUNDARY, split
from replicas import business, cluster, replicated
from restore import ctl
from stack import wait


def leader(api):
    # A materialized stripe is the first lock and 2PC primary.
    return next(r["leader"]["store_id"] for r in business(api) if r["start_key"] < BOUNDARY)


@contextmanager
def stopped(nodes):
    held = []
    try:
        for node in nodes:
            assert node.poll() is None
            node.send_signal(signal.SIGSTOP)
            held.append(node)
        yield
    finally:
        for node in held:
            if node.poll() is None:
                node.send_signal(signal.SIGCONT)


def interrupt(pd, api, nodes, warm, majority, cmd, read, expected):
    with blocked(pd, "prewritten", cmd, timeout=6000 if majority else 45000) as (gate, proc, c):
        victim = leader(api)
        paused = [nodes[victim]]
        if majority:
            paused.append(next(n for i, n in nodes.items() if i != victim))
        with stopped(paused):
            gate.resume()
            wait((gate.path / f"pending-{victim}").exists, proc, timeout=4)
            if majority:
                # A warmed cache must still validate its version with TiKV.
                assert warm(*read).startswith("-ERR storage")
                reply = c.read()
                assert reply.startswith("-UNKNOWN"), reply
            else:
                crash(nodes[victim])
                wait(lambda: all(r.get("leader", {}).get("store_id") in set(nodes)-{victim}
                                 for r in business(api)), timeout=80)
                reply = c.read()
                assert reply == expected or str(reply).startswith("-UNKNOWN"), reply
        assert c.stats()["bifrost_txn_begin_calls"] == 1
    if majority:
        wait(lambda: replicated(business(api), nodes), timeout=90)
    if reply != expected:
        time.sleep(21)
    return victim, reply


def check(pd, api, nodes, warm, majority, field=None):
    tag = "noquorum" if majority else "election"
    key, rid = "{" + tag + "}k", token(300000)
    if field is None:
        assert warm("BR.SET", key, 40, "PX", 300000) == "OK"
        read, incr, base = ("BR.GET", key), ("BR.INCRBY", key), 1
    else:
        assert warm("BR.HSET", key, field, 40, "other", 8) == 2
        assert warm("BR.PEXPIRE", key, 300000) == 1
        read, incr, base = ("BR.HGET", key, field), ("BR.HINCRBY", key, field), 2
    assert warm(*read) == warm(*read) == b"40"
    cmd = (*incr, 2, "ID", rid)
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, read, 42)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as fresh:
        fresh.conn.settimeout(25)
        result = fresh("BR.RESULT", key, rid)
        assert result in (None, 42) and (reply != 42 or result == 42), (reply, result)
        number = 42 if result == 42 else 40
        for reader in (fresh, warm):
            assert reader(*read) == str(number).encode()
            if field is not None:
                assert reader("BR.HLEN", key) == 2
                assert reader("BR.HMGET", key, field, "other") == [str(number).encode(), b"8"]
            assert reader("BR.RESULT", key, rid) == result
            assert 0 < reader("BR.PTTL", key) <= 300000
        if result == 42:
            assert fresh(*cmd) == 42
        assert ctl(pd, slot(tag)).endswith(f" revision={base + int(result == 42)}")
        assert fresh(*incr, 10) == number + 10
        assert warm(*read) == str(number + 10).encode()
        print(tag, "primary", victim, "reply", reply, "receipt", result, "value", number, flush=True)


def run(field=None, scenario=check):
    with cluster() as (endpoint, api, nodes):
        wait(lambda: replicated(business(api), nodes), timeout=100)
        separated = split(endpoint, replicas=3)
        wait(lambda: separated() and len(business(api)) == 2 and
             replicated(business(api), nodes), timeout=60)
        with valkey(f"pd_endpoints={endpoint}", "cache_entries=64", "timeout_ms=3000") as port:
            with Client(port) as observer:
                scenario(endpoint, api, nodes, observer, True, field)
                scenario(endpoint, api, nodes, observer, False, field)
        assert separated()


if __name__ == "__main__":
    run()
