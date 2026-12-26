"""Cross-key writes, per-command failures and independent Valkey writers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random
import time
from threading import Barrier

from module import Client, encode, valkey
from stack import tikv, wait


def mixed(port):
    # All members have distinct business keys. Verify every reply and value,
    # including integer errors, overflows and overwrites of binary strings.
    with ExitStack() as stack:
        clients = [stack.enter_context(Client(port)) for _ in range(80)]
        ctrl = clients[0]
        keys = [b"batch:\x00" + bytes([i]) for i in range(len(clients))]
        for i, key in enumerate(keys):
            initial = [b"x", str(2**63 - 1).encode(), b"0", b"0"][i % 4]
            assert ctrl("BR.SET", key, initial) == "OK"
            assert ctrl("BR.GET", key) == initial
        before = ctrl.stats()
        for n in range(1, 9):
            for i, client in enumerate(clients):
                args = (("BR.SET", keys[i], keys[i] + bytes([n])) if i % 4 == 3 else
                        ("BR.INCRBY", keys[i], 1))
                client.conn.sendall(encode(*args))
            for i, client in enumerate(clients):
                expected = ["-ERR value is not an integer or out of range",
                            "-ERR increment or decrement would overflow", n, "OK"]
                assert (reply := client.read()) == expected[i % 4], (i, reply)
        after = ctrl.stats()
        assert after["bifrost_errors"] - before["bifrost_errors"] == 320
        assert after["bifrost_cross_isolated"] > before["bifrost_cross_isolated"]
        assert after["bifrost_cross_batches"] > before["bifrost_cross_batches"]
        for i, key in enumerate(keys):
            expected = [b"x", str(2**63 - 1).encode(), b"8", key + bytes([8])]
            assert ctrl("BR.GET", key) == expected[i % 4]
        print("Mixed writes: 320 expected errors, 320 committed updates", after, flush=True)


def writers(pd):
    # Exercise real pre-mutation conflicts with separate transaction clients.
    with ExitStack() as stack:
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=128"))
                 for _ in range(2)]
        race(ports)
        print("Two writers verified 2880 increments, including cached reads", flush=True)


def race(ports, allow_unavailable=False, hot=False):
    with ExitStack() as stack:
        a, b = [stack.enter_context(Client(port)) for port in ports]
        workers, per_worker = (2, 50) if hot else (48, 60)
        keys = ["shared:hot"] if hot else [f"shared:{i}" for i in range(128)]
        for key in keys:
            assert a("BR.SET", key, 0) == "OK"
            assert b("BR.GET", key) == b"0"
        before = [a.stats(), b.stats()]
        times = []
        barrier = Barrier(workers, timeout=10, action=lambda: times.append(time.perf_counter()))

        def increments(worker):
            rng = random.Random(worker)
            with Client(ports[worker % 2]) as client:
                barrier.wait()
                results = []
                for _ in range(per_worker):
                    key = rng.choice(keys)
                    results.append((key, client("BR.INCRBY", key, 1)))
                return results, time.perf_counter()

        replies = {key: [] for key in keys}
        unavailable = 0
        with ThreadPoolExecutor(workers) as pool:
            for result, end in pool.map(increments, range(workers)):
                times.append(end)
                for key, reply in result:
                    if isinstance(reply, int):
                        replies[key].append(reply)
                    else:
                        assert allow_unavailable and reply == "-ERR storage unavailable", (key, reply)
                        unavailable += 1
        metrics = {}
        if "bifrost_commit_2pc" in before[0]:
            after = [a.stats(), b.stats()]
            for k in ("lock_deadlocks", "lock_conflicts", "lock_retries", "lock_exhausted",
                      "cross_lock_splits", "commit_1pc", "commit_2pc", "commit_unconfirmed",
                      "rollback_failed", "unknown", "txn_rollback_calls"):
                name = "bifrost_" + k
                metrics[k] = sum(y[name] - x[name] for x, y in zip(before, after))
            assert metrics["lock_exhausted"] == unavailable, metrics
            assert metrics["commit_unconfirmed"] == 0, metrics
            assert metrics["rollback_failed"] == metrics["unknown"] == 0, metrics
            assert metrics["lock_deadlocks"] + metrics["lock_conflicts"] == (
                metrics["cross_lock_splits"] + metrics["lock_retries"] + metrics["lock_exhausted"]), metrics
        for key, seq in replies.items():
            assert sorted(seq) == list(range(1, len(seq) + 1))
            assert a("BR.GET", key) == b("BR.GET", key) == str(len(seq)).encode()
        elapsed = max(times) - times[0]
        success = sum(map(len, replies.values()))
        assert success + unavailable == workers * per_worker
        if hot:
            assert metrics["commit_2pc"] == success and metrics["commit_1pc"] == 0, metrics
        return dict(success=success, unavailable=unavailable, elapsed_s=round(elapsed, 6),
                    ops_s=round(success / elapsed, 1), **metrics)


def discarded(port, ctrl):
    keys = [f"discard:{i}" for i in range(64)]
    for key in keys:
        assert ctrl("BR.SET", key, 0) == "OK"
    start = ctrl.stats()
    with ExitStack() as stack:
        clients = [stack.enter_context(Client(port)) for _ in keys]
        for client, key in zip(clients, keys):
            client.conn.sendall(encode("BR.INCRBY", key, 1))
        wait(lambda: ctrl.stats()["bifrost_accepted"] == start["bifrost_accepted"] + len(keys))
    wait(lambda: ctrl.stats()["bifrost_inflight"] == 0)
    assert ctrl.stats()["bifrost_cross_keys"] > start["bifrost_cross_keys"]
    assert all(ctrl("BR.GET", key) == b"1" for key in keys)
    return keys


if __name__ == "__main__":
    with tikv() as endpoint:
        writers(endpoint)
        with valkey(f"pd_endpoints={endpoint}", "cache_entries=128") as server:
            mixed(server)
            with Client(server) as conn:
                discarded(server, conn)
                assert conn("MODULE", "UNLOAD", "bifrost") == "OK"
