"""Condition failure on the final item must leave all previous keys unchanged."""
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import time

from gate import blocked
from module import Client, valkey
from p4_commit import AFTER, BEFORE, inject
from p5_restore import decode, encode
from p9_keys import A, B, F, KEYS, SEED, put, run, wait
from p10_cas import race
from p10_version import version
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

C = b"{demo}c"


def mixed(c, port):
    for proto in (2, 3):
        assert c("HELLO", proto)
        names = KEYS+[A, B, C]
        for k, kind in zip(names, [*SEED, None, None, "string"]):
            put(c, k, kind)
        for k in (KEYS[0], KEYS[2]):
            assert c("BR.PEXPIRE", k, 600000) == 1
        terms = [("KEEP", F), ("DEL",), ("PERSIST",), ("PEXPIRE", 600000),
                 ("CHECK",), ("PX", 600000, "ID"), ("SET", b""), ("DEL",)]
        vs = [version(c, k) for k in names]
        args = [v for k, t, term in zip(names, vs, terms) for v in (k, t, *term)]
        ident = token(600000)+bytes([proto])
        cmd = ("BR.APPLY", 8, *args, "ID", ident)
        assert c("COMMAND", "GETKEYS", *cmd) == names
        assert race(port, lambda peer, _: peer(*cmd)) == [1]*12
        assert c("BR.RESULT", KEYS[0], ident, "WITHSTATUS") == [b"COMMITTED", 1]
        assert c("BR.MGET", KEYS[0], A, B, C) == [F, b"ID", b"", None]
        assert c("BR.TYPE", KEYS[1]) == "none"
        assert c("BR.PTTL", KEYS[2]) == -1 and version(c, KEYS[4]) == vs[4]
        for k in (KEYS[0], KEYS[3], A):
            assert 0 < c("BR.PTTL", k) <= 600000
        assert c("BR.APPLY", 1, KEYS[0], vs[0], "SET", F, "ID", ident).startswith("-IDCONFLICT")
        assert c(*cmd[:-1], ident+b"0") == 0
        assert c("BR.RESULT", KEYS[0], ident+b"0") == 0
        before = [c("BR.GETV", k) for k in (A, B, C)]
        start = ("BR.APPLY", 3, A, before[0][1], "DEL", B, before[1][1], "SET", F)
        error = ident+b"error"
        for last, expected in [
            ((C, before[2][1], "DEL"), 0),
            ((B, before[1][1], "DEL"), "-ERR"),
            ((C, vs[-1], "CHECK"), 0),
            ((C, before[2][1], "PX", 2**63-1, "bad"), "-ERR"),
            ((KEYS[3], version(c, KEYS[3]), "SET", F), "-WRONGTYPE"),
            ((b"other", before[2][1], "DEL"), "-CROSSSLOT"),
        ]:
            trial = start+last
            if expected == 0:
                assert c(*trial) == 0
            else:
                reply = c(*trial, "ID", error)
                assert reply.startswith(expected), (last, reply)
                assert c("BR.RESULT", A, error, "WITHSTATUS") == [b"MISSING", None]
            assert [c("BR.GETV", k) for k in (A, B, C)] == before
        for args in [(0,), (9,), (1, A, version(c), "CHECK"), (1, A, version(c), "PX", 1),
                     (1, A, version(c), "DEL", "ID"), (1, A, version(c), b"SET\0", F)]:
            assert c("BR.APPLY", *args).startswith("-ERR")
        assert c("BR.APPLY", 1, A, version(c), "SET", "ID") == 1
    assert c("HELLO", 2)


def model(c, port):
    keys = [A, B, C]
    c("BR.DEL", *keys)
    values, stale = [None]*3, {}
    rng = Random(1303)
    for i in range(2000):
        before = c("BR.MGETV", *keys)
        assert [r[0] for r in before] == values
        cmd, future, ok, changed = ["BR.APPLY", 3], values.copy(), True, set()
        for rank, j in enumerate(rng.sample(range(3), 3)):
            op = rng.choice(["SET", "KEEP", "DEL"] + (["CHECK"] if rank else []))
            t = stale[j] if j in stale and rng.randrange(4) == 0 else before[j][1]
            cmd.extend([keys[j], t, op])
            ok &= t == before[j][1]
            if op == "CHECK":
                continue
            changed.add(j)
            if op == "DEL":
                ok &= future[j] is not None
                future[j] = None
            else:
                future[j] = rng.choice([b"", F, b"same"])
                cmd.append(future[j])
        assert c(*cmd) == int(ok), i
        if ok:
            values = future
        after = c("BR.MGETV", *keys)
        assert [r[0] for r in after] == values
        for j in range(3):
            assert (before[j][1] != after[j][1]) == (ok and j in changed)
            if ok and j in changed:
                stale[j] = before[j][1]
    print("Seed 1303 mixed atomic transitions passed", i+1)


def faults(folder):
    backup, broken = folder/"data", folder/"bad"
    cases = []
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}", "cache_entries=16") as p, Client(p) as c:
            for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
                if i == 1:
                    separated = split(pd)
                x, y, z = [f"{{mixed{i}}}{j}".encode() for j in range(3)]
                put(c, x, "list")
                put(c, y, "string")
                put(c, z, "set")
                assert c("BR.LINDEX", x, 0) == F and c("BR.GET", y) == F
                rid = token(900000)
                cmd = ("BR.APPLY", 3, x, version(c, x), "DEL", y, version(c, y), "PX", 600000,
                       b"next", z, version(c, z), "PEXPIRE", 600000, "ID", rid)
                inject(pd, point, cmd, 1)
                if point in BEFORE:
                    deadline = time.monotonic()+21
                cases.append((x, y, z, cmd, point not in BEFORE))
            time.sleep(max(0, deadline-time.monotonic()))
            verify(c, cases)
            put(c, A, "string")
            put(c, B, "hash")
            assert c("BR.PEXPIRE", B, 2500) == 1
            cmd = ("BR.APPLY", 2, A, version(c), "DEL", B, version(c, B), "CHECK")
            with blocked(pd, "compare_locked", cmd) as (gate, _, r):
                assert c("BR.PTTL", B) > 0
                wait(lambda: c("BR.TYPE", B) == "none")
                gate.resume()
                assert r.read() == 0 and c("BR.GET", A) == F
        ctl("export", pd, backup)
        assert separated()
    with tikv() as pd:
        magic = b"BFRST007"
        rows = decode(backup.read_bytes(), magic)
        for old, new in [(b"BR.APPLY", b"BR.DUMMY"), (b"PEXPIRE", b"INVALID"), (b"DEL", b"SET")]:
            invalid = {k: v.replace(old, new, 1) if k[0] == 3 else v for k, v in rows.items()}
            assert invalid != rows
            broken.write_bytes(encode(invalid, magic))
            ctl("import", pd, broken, reject="invalid Bifrost record")
        ctl("import", pd, backup)
        with valkey(f"pd_endpoints={pd}") as p, Client(p) as c:
            verify(c, cases)
        ctl("verify", pd, backup)
    print("Mixed actions, expired guard, seven commit points, corruption and restore passed")


def verify(c, cases):
    for x, y, z, cmd, committed in cases:
        assert c("BR.RESULT", x, cmd[-1]) == (1 if committed else None)
        if committed:
            assert c(*cmd) == 1
        assert c("BR.LINDEX", x, 0) == (None if committed else F)
        assert c("BR.GET", y) == (b"next" if committed else F)
        assert c("BR.SISMEMBER", z, F) == 1
        for k in (y, z):
            ttl = c("BR.PTTL", k)
            assert 0 < ttl <= 600000 if committed else ttl == -1


if __name__ == "__main__":
    run(mixed, model)
    with TemporaryDirectory(prefix="bifrost-p13-") as tmp:
        faults(Path(tmp))
