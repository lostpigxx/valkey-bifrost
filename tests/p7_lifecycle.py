"""Force races at source lock, new output lock, cache fill and sweep."""
from gate import blocked, complete, control
from module import Client, valkey
from p6_set import A, B, K, F
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd, c):
    assert c("BR.ZADD", A, 1, F, 2, "x") == 2
    assert c("BR.ZADD", B, 4, F) == 1
    with blocked(pd, "locking", ("BR.ZUNIONSTORE", K, 2, A, B)) as (gate, _, writer):
        assert c("BR.ZINCRBY", A, 1, F) == b"2"
        gate.resume()
        assert writer.read() == 2
    assert c("BR.ZSCORE", K, F) == b"6"
    assert c("BR.PEXPIRE", B, 2500) == 1
    with blocked(pd, "set_output", ("BR.ZDIFFSTORE", K, 2, A, B)) as (gate, _, writer):
        assert c("BR.PTTL", B) > 0
        wait(lambda: c("BR.TYPE", B) == "none")
        gate.resume()
        assert writer.read() == 2
    assert c("BR.ZSCORE", K, F) == b"2"
    with blocked(pd, "zset_fill", ("BR.ZSCORE", K, F), "cache_entries=16") as (gate, _, slow):
        with Client(slow.conn.getpeername()[1]) as new:
            assert c("BR.ZADD", K, 9, F) == 0 and new("BR.ZSCORE", K, F) == b"9"
            gate.resume()
            assert slow.read() == b"2" and new("BR.ZSCORE", K, F) == b"9"
            assert new.stats()["bifrost_cache_hits"] > 0
    args = (pd, 903, "sweep", 1, 1)
    assert ctl(*args).endswith("fields_deleted=6")
    assert c("BR.PEXPIRE", K, 450) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    with control("candidate", *args) as (gate, proc):
        assert c("BR.HSET", K, F, 42) == 1 and c("BR.EXPIRE", K, 300) == 1
        state = ctl(pd, 903)
        gate.resume()
        assert complete(proc) == "slot=903 data_deleted=0 receipts_deleted=0 fields_deleted=4"
        assert ctl(pd, 903) == state and c("BR.HGET", K, F) == b"42"
    assert c("BR.PEXPIRE", A, 400) == 1
    wait(lambda: c("BR.TYPE", A) == "none")
    assert ctl(*args) == "slot=903 data_deleted=1 receipts_deleted=0 fields_deleted=4"
    assert ctl(*args) == "slot=903 data_deleted=0 receipts_deleted=0"
    assert c("BR.ZADD", A, 8, F) == 1 and c("BR.ZSCORE", A, F) == b"8"
    # Disconnect at a confirmed admission point. Query independently,
    # without replaying the command while its outcome is still unknown.
    from receipts import token
    rid = token(120000)
    cmd = ("BR.ZINCRBY", A, ".25", F, "ID", rid)
    with blocked(pd, "staged", cmd) as (gate, _, lost):
        lost.file.close()
        lost.conn.close()
        assert c("BR.RESULT", A, rid) is None
        gate.resume()
        wait(lambda: c("BR.RESULT", A, rid) == b"8.25")
    assert c(*cmd) == c("BR.ZSCORE", A, F) == b"8.25"
    ctl(pd, 903, 1, 1, 7)
    assert c("BR.ZSCORE", A, F).startswith("-FENCED")
    assert c("BR.ZADD", A, 9, F).startswith("-FENCED")
    ctl(*args, reject="FENCED")
    print("ZSet current reads, expiry during lock, stale fill/sweep and fencing passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        separated = split(endpoint)
        with valkey(f"pd_endpoints={endpoint}", "cache_entries=32") as port, Client(port) as client:
            check(endpoint, client)
        assert separated()
