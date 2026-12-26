"""Crash only a locally spawned, disposable TiKV after acknowledged writes."""
from contextlib import ExitStack

from cross import discarded
from module import Client, encode, valkey
from stack import restartable_tikv, wait


def check():
    with restartable_tikv() as (pd, start):
        with valkey(f"pd_endpoints={pd}", "cache_entries=32", "timeout_ms=1500") as port:
            with Client(port) as c:
                key = "{crash}counter"
                with start() as kv:
                    assert c("BR.SET", key, 0) == "OK"
                    with ExitStack() as stack:
                        clients = [stack.enter_context(Client(port)) for _ in range(64)]
                        for client in clients:
                            client.conn.sendall(encode("BR.INCRBY", key, 1))
                        assert sorted(client.read() for client in clients) == list(range(1, 65))
                    assert c("BR.GET", key) == c("BR.GET", key) == b"64"
                    assert c.stats()["bifrost_cache_hits"] > 0
                    keys = discarded(port, c)
                    kv.kill()
                    kv.wait(timeout=10)
                assert c("BR.GET", key).startswith("-ERR storage")
                assert c("BR.INCRBY", key, 1).startswith(("-ERR storage", "-UNKNOWN"))
                wait(lambda: c.stats()["bifrost_inflight"] == 0)
                with start():
                    wait(lambda: c("BR.GET", key) == b"64")
                    assert all(c("BR.GET", k) == b"1" for k in keys)
                    assert c("BR.INCRBY", key, 10) == 74
                    assert c("BR.GET", key) == b"74"
                    print("Cached reads failed closed during outage. Acknowledged sequence survived restart.")


if __name__ == "__main__":
    check()
