"""Snapshot consistency, expiry at the last lock, disconnect and handoff."""
from gate import blocked
from module import Client, valkey
from p9_keys import A, B, F, put
from p10_version import version
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd, c, warm):
    put(c, A, "hash")
    put(c, B, "string")
    for _ in range(2):
        assert warm("BR.HGET", A, F) == b"" and warm("BR.GET", B) == F
    assert warm.stats()["bifrost_cache_hits"] >= 2
    v = version(c)
    with blocked(pd, "version_field", ("BR.HGETV", A, F)) as (gate, _, r):
        assert c("BR.HCAS", A, v, F, "changed") == 1
        gate.resume()
        assert r.read() == [b"", v]
    assert warm("BR.HGET", A, F) == b"changed"
    before = version(c, B)
    assert c("BR.PEXPIRE", A, 2500) == 1
    guard = ("BR.MCAS", 1, B, before, "wrong", "CHECK", 1, A, version(c))
    with blocked(pd, "compare_locked", guard) as (gate, _, w):
        assert c("BR.PTTL", A) > 0
        wait(lambda: c("BR.TYPE", A) == "none")
        gate.resume()
        assert w.read() == 0
    missing = version(c)
    assert c("BR.GETV", B) == [F, before]
    ctl(pd, 903, "sweep", 1, 1)
    assert version(c) != missing and c("BR.CAS", A, missing, "wrong") == 0
    with blocked(pd, "locking", ("BR.CAS", B, before, "wrong")) as (gate, _, w):
        assert c("BR.SET", B, F) == "OK"
        gate.resume()
        assert w.read() == 0
    rid = token(600000)
    cmd = ("BR.MCAS", 2, A, version(c), "first", B, version(c, B), "second", "ID", rid)
    with blocked(pd, "staged", cmd) as (gate, _, lost):
        lost.file.close()
        lost.conn.close()
        assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"MISSING", None]
        gate.resume()
        wait(lambda: c("BR.RESULT", A, rid, "WITHSTATUS") == [b"COMMITTED", 1])
    assert warm("BR.GET", B) == b"second" and warm("BR.GET", A) == b"first"
    old = ("BR.CASDEL", A, version(c))
    with blocked(pd, "locking", old) as (gate, _, w):
        ctl(pd, 903, 1, 1, 7)
        gate.resume()
        assert w.read().startswith("-FENCED")
    for args in (cmd, old, ("BR.GETV", A), ("BR.GET", B), ("BR.RESULT", A, rid)):
        assert warm(*args).startswith("-FENCED")
    with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as p, Client(p) as fresh:
        assert fresh(*old) == 0 and fresh(*cmd) == 1
        assert fresh("BR.MGET", A, B) == [b"first", b"second"]
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=0")
    print("Snapshot, cache, locked expiry, sweep, disconnect and fencing passed")


if __name__ == "__main__":
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as p, valkey(f"pd_endpoints={pd}", "cache_entries=16") as q:
            with Client(p) as c, Client(q) as warm:
                check(pd, c, warm)
        assert separated()
