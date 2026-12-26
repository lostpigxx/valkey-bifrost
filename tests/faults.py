"""Two Valkeys, a disposable split TiKV, and no externally supplied endpoints."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import random
from threading import Barrier, Lock
import time

from module import Client, encode, valkey
from regions import split
from stack import tikv, wait

# Pinned tikv-client MAX_TTL (transaction.rs), plus the same expiry margin
# as tests/locked.rs. Process exit stops renewal of pessimistic locks.
LOCK_EXPIRY_SECONDS = 21


def race(ports):
    keys = [f"race:{i}" for i in range(128)]
    barrier = Barrier(100, timeout=30)
    # Once any client observed n, a read starting later cannot observe < n.
    floor = dict.fromkeys(keys, 0)
    replies = {key: [] for key in keys}
    lock = Lock()

    def run(worker):
        rng = random.Random(worker)
        with Client(ports[worker % 2]) as c:
            barrier.wait()
            for _ in range(240):
                key = rng.choice(keys)
                if worker < 24:
                    n = c("BR.INCRBY", key, 1)
                    assert type(n) is int, n
                    with lock:
                        floor[key] = max(floor[key], n)
                        replies[key].append(n)
                else:
                    with lock:
                        lower = floor[key]
                    n = int(c("BR.GET", key))
                    assert n >= lower, (key, n, lower)
                    with lock:
                        floor[key] = max(floor[key], n)

    with ExitStack() as stack:
        ctrls = [stack.enter_context(Client(p)) for p in ports]
        for key in keys:
            assert ctrls[0]("BR.SET", key, 0) == "OK"
            assert ctrls[1]("BR.GET", key) == b"0"
        before = [c.stats() for c in ctrls]
        with ThreadPoolExecutor(100) as pool:
            list(pool.map(run, range(100)))
        for key, values in replies.items():
            assert sorted(values) == list(range(1, len(values) + 1))
            assert floor[key] <= len(values)
            assert all(c("BR.GET", key) == str(len(values)).encode() for c in ctrls)
        assert sum(map(len, replies.values())) == 5760
        after = [c.stats() for c in ctrls]

        def total(name):
            key = "bifrost_" + name
            return sum(y[key] - x[key] for x, y in zip(before, after))

        for name in ("unknown", "errors", "timeouts", "client_timeouts", "rejected",
                     "rollback_failed", "commit_unconfirmed", "lock_exhausted", "commit_1pc"):
            assert total(name) == 0, name
        assert total("commit_2pc") > 0
        print(json.dumps(dict(reads=18240, increments=5760, confirmed=total("commit_2pc"),
                              deadlocks=total("lock_deadlocks"), conflicts=total("lock_conflicts"),
                              point_resolutions=total("read_lock_points"))), flush=True)


def same_lane(i):
    # Tag fixes the slot. Choose the last byte to make stripe() return 0.
    key = f"{{restart}}:{i}:".encode()
    h = 0xc5
    for b in key:
        h = ((h ^ b) * 0x93) & 255
    return key + bytes([h])


def crash(pd, cached):
    keys = [same_lane(i) for i in range(96)]
    with valkey(f"pd_endpoints={pd}", with_process=True) as (port, proc), ExitStack() as cx:
        ctrl = cx.enter_context(Client(port))
        for key in keys:
            assert ctrl("BR.SET", key, 0) == "OK"
            assert cached("BR.GET", key) == b"0"
        clients = [cx.enter_context(Client(port)) for _ in keys]
        initial = ctrl.stats()["bifrost_accepted"]
        for c, key in zip(clients, keys):
            c.conn.sendall(encode("BR.INCRBY", key, 1))
        assert clients[0].read() == 1
        wait(lambda: ctrl.stats()["bifrost_accepted"] == initial + len(keys))
        pending = ctrl.stats()["bifrost_inflight"]
        assert pending > 0
        proc.kill()
        proc.wait(timeout=10)
        locks_expire = time.monotonic() + LOCK_EXPIRY_SECONDS

    # A snapshot can see committed data through a pure pessimistic lock.
    # Check acknowledged data immediately, retrying only transient read errors.
    with valkey(f"pd_endpoints={pd}") as fresh, Client(fresh) as c:
        def visible():
            for reader in (c, cached):
                reply = reader("BR.GET", keys[0])
                if reply in ("-ERR storage read timeout", "-ERR storage unavailable"):
                    return False
                assert reply == b"1", (keys[0], reply)
            return True

        wait(visible, timeout=45)
        # Snapshot visibility alone does not establish write readiness. Give
        # orphaned locks their TTL before taking the baseline for new writes.
        time.sleep(max(0, locks_expire - time.monotonic()))
        values = [int(c("BR.GET", key)) for key in keys]
        assert values[0] == 1 and set(values) <= {0, 1}
        for key, value in zip(keys, values):
            assert int(cached("BR.GET", key)) == value
            # Send exactly once. Never retry a write, including on UNKNOWN.
            reply = c("BR.INCRBY", key, 10)
            assert reply == value + 10, (key, value, reply)
            assert int(cached("BR.GET", key)) == value + 10
        print(json.dumps(dict(admitted=len(keys), pending_before_crash=pending,
                              observed_after_restart=sum(values))), flush=True)


if __name__ == "__main__":
    with tikv() as endpoint, valkey(f"pd_endpoints={endpoint}", "cache_entries=128") as warm:
        separated = split(endpoint)
        with valkey(f"pd_endpoints={endpoint}") as cold:
            race([cold, warm])
        with Client(warm) as observer:
            crash(endpoint, observer)
        assert separated()
