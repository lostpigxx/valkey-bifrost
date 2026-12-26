"""Correctness-only recovery after losing a real TiKV Region leader."""
from contextlib import ExitStack

from module import Client, encode, valkey
from receipts import token
from regions import split
from replicas import business, cluster, failover, replicated
from stack import wait


def check():
    with cluster() as (pd, api, nodes), ExitStack() as stack:
        wait(lambda: replicated(business(api), nodes), timeout=100)
        separated = split(pd, replicas=3)
        wait(lambda: separated() and len(business(api)) == 2 and
             replicated(business(api), nodes), timeout=60)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32"))
                 for _ in range(2)]
        a, b = [stack.enter_context(Client(p)) for p in ports]
        x, y = "{leader}x", "{leader}y"
        rid = token(300000)
        assert a("BR.MSET", x, 40, y, b"\0\xff") == "OK"
        assert b("BR.GET", x) == b("BR.GET", x) == b"40"
        assert a("BR.PEXPIRE", x, 300000) == 1
        before = a.stats()["bifrost_accepted"]
        with Client(ports[0]) as lost:
            lost.conn.sendall(encode("BR.INCRBY", x, 2, "ID", rid))
            wait(lambda: a.stats()["bifrost_accepted"] == before + 1)
        wait(lambda: a.stats()["bifrost_inflight"] == 0)

        # The helper only terminates a TiKV process started by cluster().
        failover(api, nodes, [a, b])
        assert separated()
        assert b("BR.RESULT", x, rid) == 42
        assert b("BR.INCRBY", x, 2, "ID", rid) == 42
        assert b("BR.GET", x) == b"42"
        assert a("BR.MGET", x, y) == [b"42", b"\0\xff"]
        assert 0 < b("BR.PTTL", x) <= 300000
        assert b("BR.MSET", x, 43, y, 43) == "OK"
        assert a("BR.MGET", x, y) == [b"43", b"43"]
        assert a("BR.RESULT", x, rid) == 42
        print("Lost reply, cached read, TTL, receipt and atomic pair survived leader loss")


if __name__ == "__main__":
    check()
