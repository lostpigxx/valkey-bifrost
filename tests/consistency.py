"""Deterministic sequential oracle across two independently cached modules."""
from contextlib import ExitStack
import random

from module import Client, valkey
from regions import split
from stack import tikv


def check(pd):
    separated = split(pd)
    rng = random.Random(310)
    keys = [b"{same}\0" + bytes([i]) for i in range(8)] + [b"", b"\xff"]
    model = {}
    with ExitStack() as stack:
        clients = [stack.enter_context(Client(stack.enter_context(
            valkey(f"pd_endpoints={pd}", "cache_entries=16")))) for _ in range(2)]
        for step in range(400):
            key = rng.choice(keys)
            c = clients[step % 2]
            op = rng.choice(["BR.GET", "BR.SET", "BR.DEL", "BR.INCRBY"])
            args = []
            if op == "BR.GET":
                expected = model.get(key)
            elif op == "BR.SET":
                model[key] = rng.choice([b"", b"\0x", b"0", b"-2", b"9223372036854775807"])
                args = [model[key]]
                expected = "OK"
            elif op == "BR.DEL":
                expected = int(model.pop(key, None) is not None)
            else:
                delta = rng.choice([-1, 0, 1])
                args = [delta]
                try:
                    expected = int(model.get(key, b"0")) + delta
                except ValueError:
                    expected = "-ERR value is not an integer or out of range"
                else:
                    if -(2**63) <= expected < 2**63:
                        model[key] = str(expected).encode()
                    else:
                        expected = "-ERR increment or decrement would overflow"
            actual = c(op, key, *args)
            assert actual == expected, (step, op, key, actual, expected)
            assert all(reader("BR.GET", key) == model.get(key) for reader in clients), step
        for c in clients:
            assert all(c("BR.GET", k) == model.get(k) for k in keys)
            assert c.stats()["bifrost_cache_hits"] > 0
        assert separated()
        print("400 sequential operations matched the model on both readers")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
