"""Sweep must discard only expired objects and physically obsolete generations."""
from gate import complete, control
from module import Client, valkey
from p5_hash import K, F
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd):
    separated = split(pd)
    args = (pd, 903, "sweep", 1, 1)
    with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port, Client(port) as c:
        rid = token(300000)
        short = token(1200)
        assert c("BR.HSET", K, F, 1, "", 2) == 2
        assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 3
        assert c("BR.HINCRBY", K, F, 1, "ID", short) == 4
        assert c("BR.PEXPIRE", K, 1300) == 1
        wait(lambda: c("BR.TYPE", K) == "none")
        with control("candidate", *args) as (gate, proc):
            assert c("BR.HSETNX", K, F, 42) == 1
            assert c("BR.PEXPIRE", K, 300000) == 1
            state = ctl(pd, 903)
            gate.resume()
            assert complete(proc) == "slot=903 data_deleted=0 receipts_deleted=1 fields_deleted=2"
            assert ctl(pd, 903) == state
        assert c("BR.HGETALL", K) == [F, b"42"]
        assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 3
        assert c("BR.RESULT", K, short).startswith("-IDEXPIRED")
        assert c("BR.HGET", K, F) == b"42" and c("BR.PTTL", K) > 0
        assert c("BR.PEXPIRE", K, 300) == 1
        wait(lambda: c("BR.HLEN", K) == 0)
        assert ctl(*args) == "slot=903 data_deleted=1 receipts_deleted=0 fields_deleted=1"
        assert ctl(*args) == "slot=903 data_deleted=0 receipts_deleted=0"
        assert c("BR.HINCRBY", K, F, 1) == 1
        assert c("BR.DEL", K) == 1
        assert c("BR.HSET", K, F, 9) == 1
        assert c("BR.SET", K, "s") == "OK"
        assert ctl(*args).endswith("fields_deleted=2")
        assert c("BR.GET", K) == b"s" and c("BR.RESULT", K, rid) == 3
        assert separated()
        print("Stale candidate, Hash expiry, overwrite, old generations and receipts passed")


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
