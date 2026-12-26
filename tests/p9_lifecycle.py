"""Cross-type current reads, held locks, cache versions and ownership changes."""
from gate import blocked, complete, control
from module import Client, valkey
from p9_keys import A, B, F, put, read
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait


def check(pd, c, warm):
    sweep = (pd, 903, "sweep", 1, 1)
    put(c, A, "list")
    put(c, B, "hash")
    for _ in range(2):
        assert warm("BR.LINDEX", A, 0) == F and warm("BR.HGET", B, F) == b""
    assert warm.stats()["bifrost_cache_hits"] >= 2
    with blocked(pd, "locking", ("BR.RENAME", A, B)) as (gate, _, writer):
        assert c("BR.LSET", A, 0, "new") == "OK"
        gate.resume()
        assert writer.read() == "OK"
    assert warm("BR.LINDEX", A, 0) is None and warm("BR.LINDEX", B, 0) == b"new"
    assert warm("BR.HGET", B, F).startswith("-WRONGTYPE")
    with control("candidate", *sweep) as (gate, proc):
        assert c("BR.COPY", B, A) == 1
        assert c("BR.LSET", A, 0, "latest") == "OK"
        state = ctl(pd, 903)
        gate.resume()
        assert complete(proc).endswith("fields_deleted=5")
        assert state == ctl(pd, 903)
    assert warm("BR.LINDEX", A, 0) == b"latest" and warm("BR.LINDEX", B, 0) == b"new"
    with blocked(pd, "slot_page", ("BR.SLOTSCAN", A, 0, "TYPE", "list")) as (gate, _, reader):
        assert c("BR.DEL", A, B) == 2
        put(c, A, "set")
        gate.resume()
        assert reader.read() == [b"0", [A, B]]
    assert c("BR.SLOTSCAN", B, 0) == [b"0", [A]]
    put(c, A, "zset")
    put(c, B, "hash")
    before = read(c, B)
    assert c("BR.PEXPIRE", A, 2500) == 1
    with blocked(pd, "set_output", ("BR.RENAME", A, B)) as (gate, _, writer):
        assert c("BR.PTTL", A) > 0
        wait(lambda: c("BR.TYPE", A) == "none")
        gate.resume()
        assert writer.read() == "-ERR no such key"
    assert read(c, B) == before
    assert c("BR.PEXPIRE", B, 2500) == 1
    with blocked(pd, "locked", ("BR.MSETNX", A, "x", B, "y")) as (gate, _, writer):
        assert c("BR.PTTL", B) > 0
        wait(lambda: c("BR.TYPE", B) == "none")
        gate.resume()
        assert writer.read() == 1
    assert c("BR.MGET", A, B) == [b"x", b"y"]
    short = token(600)
    assert c("BR.COPY", A, B, "ID", short) == 0
    wait(lambda: str(c("BR.RESULT", A, short)).startswith("-IDEXPIRED"))
    assert "receipts_deleted=1 " in ctl(*sweep)
    assert ctl(pd, 903, "check", 1, 1).endswith("retired=0")
    rid = token(300000)
    cmd = ("BR.RENAME", A, B, "ID", rid)
    with blocked(pd, "staged", cmd) as (gate, _, lost):
        lost.file.close()
        lost.conn.close()
        assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"MISSING", None]
        gate.resume()
        wait(lambda: c("BR.RESULT", A, rid) == "OK")
    assert c("BR.SET", A, "recreated") == "OK"
    cursor, first = warm("BR.SLOTSCAN", A, 0, "COUNT", 1)
    assert cursor != b"0" and first == [A]
    with blocked(pd, "locking", ("BR.DEL", A, B)) as (gate, _, writer):
        ctl(pd, 903, 1, 1, 7)
        gate.resume()
        assert writer.read().startswith("-FENCED")
    for args in (cmd, ("BR.EXISTS", A, B), ("BR.SLOTSCAN", A, cursor),
                 ("BR.SLOTSCAN", A, 0), ("BR.RESULT", A, rid)):
        assert warm(*args).startswith("-FENCED")
    with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Client(port) as fresh:
        assert fresh("BR.SLOTSCAN", A, cursor).startswith("-STALECURSOR")
        assert fresh("BR.SLOTSCAN", A, 0) == [b"0", [A, B]]
        assert fresh(*cmd) == "OK" and fresh("BR.MGET", A, B) == [b"recreated", b"x"]
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=0")
    print("Whole-key locks, cache, sweep, expiration, page snapshot, disconnect and handoff passed")


if __name__ == "__main__":
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as p, valkey(f"pd_endpoints={pd}", "cache_entries=16") as q:
            with Client(p) as c, Client(q) as warm:
                check(pd, c, warm)
        assert separated()
