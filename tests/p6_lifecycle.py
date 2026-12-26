"""Controlled interleavings for Set lifetime, locks and current reads."""
from gate import blocked, complete, control
from restore import ctl
from module import Client, valkey
from p6_set import K, A, B, F
from regions import split
from stack import tikv, wait


def store_locks(pd, c):
    assert c("BR.SADD", A, F, "a") == 2
    assert c("BR.SADD", B, F) == 1
    with blocked(pd, "locking", ("BR.SUNIONSTORE", K, A, B)) as (gate, _, writer):
        assert c("BR.SADD", A, "later") == 1
        gate.resume()
        assert writer.read() == 3
    assert set(c("BR.SMEMBERS", K)) == {F, b"a", b"later"}
    assert c("BR.PEXPIRE", B, 3000) == 1
    with blocked(pd, "set_output", ("BR.SDIFFSTORE", K, A, B)) as (gate, _, writer):
        assert c("BR.PTTL", B) > 0
        assert F in c("BR.SMEMBERS", K)
        wait(lambda: c("BR.TYPE", B) == "none")
        gate.resume()
        assert writer.read() == 3
    assert set(c("BR.SMEMBERS", K)) == {F, b"a", b"later"}
    assert c("BR.DEL", K) == c("BR.DEL", A) == 1
    print("Set current read and expiry during output locking passed", flush=True)


def cache_sweep(pd, c):
    args = (pd, 903, "sweep", 1, 1)
    ctl(*args)
    assert c("BR.SADD", K, F, "stay") == 2
    with blocked(pd, "set_fill", ("BR.SISMEMBER", K, F), "cache_entries=16") as (gate, _, slow):
        with Client(slow.conn.getpeername()[1]) as new:
            assert c("BR.SREM", K, F) == 1 and new("BR.SISMEMBER", K, F) == 0
            gate.resume()
            assert slow.read() == 1
            assert new("BR.SISMEMBER", K, F) == 0
            assert new.stats()["bifrost_cache_hits"] > 0
    assert c("BR.SADD", K, F) == c("BR.PEXPIRE", K, 500) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    with control("candidate", *args) as (gate, proc):
        assert c("BR.HSET", K, F, 42) == 1 and c("BR.EXPIRE", K, 300) == 1
        state = ctl(pd, 903)
        gate.resume()
        assert complete(proc) == "slot=903 data_deleted=0 receipts_deleted=0 fields_deleted=2"
        assert ctl(pd, 903) == state
    assert c("BR.HGETALL", K) == [F, b"42"] and c("BR.PTTL", K) > 0
    assert c("BR.DEL", K) == 1 and c("BR.SADD", K, F) == 1
    assert ctl(*args).endswith("fields_deleted=1")
    assert c("BR.SMEMBERS", K) == [F]
    assert c("BR.PEXPIRE", K, 500) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    assert ctl(*args) == "slot=903 data_deleted=1 receipts_deleted=0 fields_deleted=1"
    assert ctl(*args) == "slot=903 data_deleted=0 receipts_deleted=0"
    print("Set delayed cache fill, stale sweep, cross-type recreation and expiry passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        separated = split(endpoint)
        with valkey(f"pd_endpoints={endpoint}", "cache_entries=32") as port, Client(port) as client:
            store_locks(endpoint, client)
            cache_sweep(endpoint, client)
        assert separated()
