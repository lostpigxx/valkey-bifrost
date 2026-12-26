"""Conditional TTL changes do not resurrect or rewrite replacement generations."""
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from gate import blocked
from module import Client, valkey
from p4_commit import AFTER, BEFORE, inject
from p9_keys import A, B, F, KEYS, SEED, put, read, run, wait
from p10_cas import race
from p10_version import version
from receipts import token
from regions import split
from restore import ctl
from stack import tikv


def check(c, port):
    for proto in (2, 3):
        assert c("HELLO", proto)
        ident = token(600000)+bytes([proto])
        put(c, A, None)
        t = version(c)
        assert c("BR.CASTTL", A, t, "PX", 1) == 0
        for k, kind in zip(KEYS, SEED):
            put(c, k, kind)
            saved, t = read(c, k), version(c, k)
            assert c("BR.CASTTL", k, t, "PERSIST") == 0
            for args in [(), ("PX",), ("EX", 3), ("PX", -3), ("PX", 0), ("PX", 2**63-1)]:
                assert c("BR.CASTTL", k, t, *args).startswith("-ERR")
            assert version(c, k) == t
            reply = race(port, lambda peer, _: peer("BR.CASTTL", k, t, "PX", 400000))
            assert sorted(reply) == [0]*11+[1]
            old = version(c, k)
            assert old != t and 0 < c("BR.PTTL", k) <= 400000
            assert c("BR.CASTTL", k, t, "PERSIST", "ID", ident) == 0
            cmd = ("BR.CASTTL", k, old, "PX", 800000, "ID", ident+b"s")
            assert race(port, lambda peer, _: peer(*cmd), 6) == [1]*6
            assert 400000 < c("BR.PTTL", k) <= 800000
            assert c("BR.CASTTL", k, old, "PX", 1, "ID", ident+b"s").startswith("-IDCONFLICT")
            assert c("BR.CASTTL", k, version(c, k), "PERSIST") == 1
            assert read(c, k) == saved and c("BR.PTTL", k) == -1
            assert c(*cmd) == 1 and c("BR.PTTL", k) == -1
            assert c("BR.RESULT", k, ident, "WITHSTATUS") == [b"COMMITTED", 0]
            assert c("BR.RESULT", k, ident+b"s", "WITHSTATUS") == [b"COMMITTED", 1]
    assert c("HELLO", 2)


def lifecycle(pd, c):
    put(c, A, "list")
    assert c("BR.PEXPIRE", A, 2500) == 1
    cmd = ("BR.CASTTL", A, version(c), "PX", 600000)
    with blocked(pd, "compare_locked", cmd) as (gate, _, reader):
        assert c("BR.PTTL", A) > 0
        wait(lambda: c("BR.TYPE", A) == "none")
        gate.resume()
        assert reader.read() == 0
    put(c, A, "list")
    assert c(*cmd) == 0
    v = version(c)
    assert c("BR.CASTTL", A, v, "PX", 600000) == 1
    with blocked(pd, "locking", ("BR.CASTTL", A, version(c), "PERSIST")) as (gate, _, w):
        assert c("BR.SET", A, F, "PX", 700000) == "OK"
        gate.resume()
        assert w.read() == 0
    assert c("BR.GET", A) == F and 600000 < c("BR.PTTL", A) <= 700000


def faults(path):
    pending = []
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}", "cache_entries=32") as p, Client(p) as c:
            for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
                if i == 1:
                    separated = split(pd)
                    lifecycle(pd, c)
                k = f"{{ttl-{i}}}x".encode()
                put(c, k, "hash")
                assert c("BR.HGET", k, F) == b""
                v, rid = version(c, k), token(900000)
                cmd = ("BR.CASTTL", k, v, "PX", 600000, "ID", rid)
                inject(pd, point, cmd, 1)
                if point in BEFORE:
                    deadline = time.monotonic()+21
                pending.append((k, v, rid, cmd, point not in BEFORE))
            time.sleep(max(0, deadline-time.monotonic()))
            for k, v, rid, cmd, committed in pending:
                assert c("BR.RESULT", k, rid) == (1 if committed else None)
                assert (version(c, k) != v) == committed and c("BR.HGET", k, F) == b""
                ttl = c("BR.PTTL", k)
                assert 0 < ttl <= 600000 if committed else ttl == -1
            put(c, B, "set")
            assert c("BR.PEXPIRE", B, 300000) == 1
            persist = ("BR.CASTTL", B, version(c, B), "PERSIST", "ID", token(900000))
            assert c(*persist) == 1
        assert separated()
        ctl("export", pd, path)
    with tikv() as pd:
        ctl("import", pd, path)
        with valkey(f"pd_endpoints={pd}") as p, Client(p) as c:
            assert c(*persist) == 1 and c("BR.PTTL", B) == -1
            for k, _, rid, cmd, committed in pending:
                if committed:
                    assert c(*cmd) == 1 and c("BR.RESULT", k, rid) == 1
                    assert 0 < c("BR.PTTL", k) <= 600000
                else:
                    assert c("BR.RESULT", k, rid) is None and c("BR.PTTL", k) == -1
        ctl("verify", pd, path)
        print("Lease expiry/overwrite races, seven commit points and restored deadlines passed")


if __name__ == "__main__":
    run(check)
    with TemporaryDirectory(prefix="bifrost-p12-") as tmp:
        faults(Path(tmp)/"backup")
