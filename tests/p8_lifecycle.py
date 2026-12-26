"""Controlled position reuse, lock waits, handoff, disconnection and retirement."""
from gate import blocked, complete, control
from module import Client, valkey
from p8_list import A, B, K, F, contents
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd, c):
    assert c("BR.RPUSH", K, F, "new") == 2
    with blocked(pd, "list_fill", ("BR.LINDEX", K, 0), "cache_entries=8") as (gate, _, stale):
        with Client(stale.conn.getpeername()[1]) as other:
            assert c("BR.LPOP", K) == F
            assert other("BR.LINDEX", K, 0) == b"new"
            gate.resume()
            assert stale.read() == F and other("BR.LINDEX", K, -1) == b"new"
            assert other.stats()["bifrost_cache_hits"] > 0
    assert c("BR.PEXPIRE", K, 400) == 1
    wait(lambda: c("BR.TYPE", K) == "none")
    args = (pd, 903, "sweep", 1, 1)
    with control("candidate", *args) as (gate, proc):
        assert c("BR.ZADD", K, 3, F) == 1 and c("BR.EXPIRE", K, 300) == 1
        state = ctl(pd, 903)
        gate.resume()
        assert complete(proc) == "slot=903 data_deleted=0 receipts_deleted=0 fields_deleted=1"
        assert c("BR.ZSCORE", K, F) == b"3" and ctl(pd, 903) == state
    assert c("BR.DEL", K) == 1 and ctl(*args).endswith("fields_deleted=2")
    assert c("BR.RPUSH", A, F, F) == 2 and c("BR.LPUSH", B, "old") == 1
    with blocked(pd, "locking", ("BR.LPOP", A)) as (gate, _, writer):
        assert c("BR.LPUSH", A, "prior") == 3
        gate.resume()
        assert writer.read() == b"prior"
    assert c("BR.PEXPIRE", B, 2500) == 1
    with blocked(pd, "set_output", ("BR.LMOVE", A, B, "LEFT", "RIGHT")) as (gate, _, writer):
        assert c("BR.PTTL", B) > 0
        wait(lambda: c("BR.TYPE", B) == "none")
        gate.resume()
        assert writer.read() == F
    assert contents(c, A) == contents(c, B) == [F] and c("BR.PTTL", B) == -1
    assert ctl(*args).endswith("fields_deleted=1")
    assert c("BR.PEXPIRE", A, 2500) == 1
    with blocked(pd, "set_output", ("BR.LMOVE", A, B, "RIGHT", "LEFT")) as (gate, _, writer):
        assert c("BR.PTTL", A) > 0
        wait(lambda: c("BR.TYPE", A) == "none")
        gate.resume()
        assert writer.read() is None
    assert contents(c, B) == [F]
    assert ctl(*args) == "slot=903 data_deleted=1 receipts_deleted=0 fields_deleted=1"
    short = token(450)
    assert c("BR.RPOP", A, "ID", short) is None
    wait(lambda: str(c("BR.RESULT", A, short)).startswith("-IDEXPIRED"))
    assert ctl(*args).endswith("receipts_deleted=1")
    rid = token(120000)
    command = ("BR.LPOP", B, "ID", rid)
    assert c("BR.RPUSH", B, "stay") == 2
    with blocked(pd, "staged", command) as (gate, _, lost):
        lost.file.close()
        lost.conn.close()
        assert c("BR.RESULT", B, rid, "WITHSTATUS") == [b"MISSING", None]
        gate.resume()
        wait(lambda: c("BR.RESULT", B, rid) == F)
    assert contents(c, B) == [b"stay"] and c("BR.LINDEX", B, 0) == b"stay"
    with blocked(pd, "locking", ("BR.LPOP", B)) as (gate, _, writer):
        ctl(pd, 903, 1, 1, 7)
        gate.resume()
        assert writer.read().startswith("-FENCED")
    for cmd in [command, ("BR.LINDEX", B, 0), ("BR.RESULT", B, rid, "WITHSTATUS")]:
        assert c(*cmd).startswith("-FENCED")
    ctl(*args, reject="FENCED")
    with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Client(port) as fresh:
        assert fresh(*command) == F and contents(fresh, B) == [b"stay"]
    print("List cache, current reads, expiry, sweep, lost reply and handoff passed")


if __name__ == "__main__":
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port, Client(port) as c:
            check(pd, c)
        assert separated()
