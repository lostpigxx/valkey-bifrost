"""Cross-key writes, per-command failures and independent Valkey writers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import random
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
        a, b = [stack.enter_context(Client(port)) for port in ports]
        keys = [f"shared:{i}" for i in range(128)]
        for key in keys:
            assert a("BR.SET", key, 0) == "OK"
            assert b("BR.GET", key) == b"0"
        barrier = Barrier(48, timeout=10)

        def increments(worker):
            rng = random.Random(worker)
            with Client(ports[worker % 2]) as client:
                barrier.wait()
                results = []
                for _ in range(60):
                    key = rng.choice(keys)
                    results.append((key, client("BR.INCRBY", key, 1)))
                return results

        replies = {key: [] for key in keys}
        with ThreadPoolExecutor(48) as pool:
            for result in pool.map(increments, range(48)):
                for key, reply in result:
                    assert isinstance(reply, int), (key, reply)
                    replies[key].append(reply)
        for key, seq in replies.items():
            assert sorted(seq) == list(range(1, len(seq) + 1))
            assert a("BR.GET", key) == b("BR.GET", key) == str(len(seq)).encode()
        print("Two writers verified 2880 increments, including cached reads", flush=True)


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
