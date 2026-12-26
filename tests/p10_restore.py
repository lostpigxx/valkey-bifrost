"""Check upgrade, portable receipts and invalidation of nonportable versions."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import control
from module import Client, valkey
from p5_restore import decode, encode
from p9_keys import A, B, F, SEED, KEYS, put, read
from p10_version import version
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

V6, V7 = b"BFRST006", b"BFRST007"


def damaged(rows):
    yield encode(rows, V6)
    for k, v in rows.items():
        if k[0] != 3 or v[16:18] != bytes([255, 251]):
            continue
        for wrong in (v[:-1], v+b"x", bytes(8)+v[8:], v[:8]+bytes([127])*8+v[16:],
                      v[:18]+bytes([255])*4+v[22:], v.replace(b"BR.", b"ZZ.", 1),
                      v.replace(b"{demo}", b"{evil}", 1)):
            assert wrong != v
            yield encode({**rows, k: wrong}, V7)


def drill(tmp):
    old, backup, bad, again = [tmp/x for x in ("old", "backup", "bad", "again")]
    rid = token(900000)
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            for name, kind in zip(KEYS, SEED):
                put(c, name, kind)
            assert c("BR.DELID", rid, A, B) == 0
        ctl("export", pd, old)
        assert old.read_bytes().startswith(V6)
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, old)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.PEXPIRE", KEYS[1], 600000) == 1
            empty = version(c)
            ops = [(("BR.CAS", A, empty, F, "PX", 600000), 1),
                   (("BR.CASDEL", A, empty), 0),
                   (("BR.HCAS", KEYS[1], version(c, KEYS[1]), F, F), 1)]
            for i, (cmd, expected) in enumerate(ops):
                assert c(*cmd, "ID", rid+bytes([i])) == expected
            ops.append((("BR.MCAS", 2, A, version(c), F, B, version(c, B), b"",
                         "CHECK", 1, KEYS[3], version(c, KEYS[3])), 1))
            assert c(*ops[-1][0], "ID", rid+bytes([3])) == 1
            expected_data = [read(c, k) for k in KEYS+[A, B]]
            stale = [version(c, k) for k in KEYS+[A, B]]
            state = ctl(pd, 903)
        ctl("export", pd, backup)
        original = backup.read_bytes()
        rows = decode(original, V7)
        assert sum(k[0] == 3 for k in rows) == 5 and not any(k[0] == 8 for k in rows)
        assert separated()
    with tikv() as pd:
        separated = split(pd)
        for count, raw in enumerate(damaged(rows), 1):
            bad.write_bytes(raw)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert count == 29
        assert ctl(pd, 903, "check", 1, 1).endswith("records=0 retired=0")
        bad.write_bytes(encode({}, b"BFRST001"))
        seen = set()
        for _ in range(2):
            with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
                v = version(c)
                assert v not in seen
                seen.add(v)
            ctl("import", pd, bad)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert version(c) not in seen and c("BR.CAS", A, v, F) == 0
        with control("lost_ack", "import", pd, backup) as (gate, proc):
            gate.resume()
            out, err = proc.communicate(timeout=40)
            assert proc.returncode and "UNKNOWN" in err and not out
        ctl("verify", pd, backup)
        assert ctl(pd, 903) == state
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"COMMITTED", 0]
            for i, (cmd, expected) in enumerate(ops):
                ident = rid+bytes([i])
                key = cmd[2] if cmd[0] == "BR.MCAS" else cmd[1]
                assert c("BR.RESULT", key, ident, "WITHSTATUS") == [b"COMMITTED", expected]
                assert c(*cmd, "ID", ident) == expected
            for k, t in zip(KEYS+[A, B], stale):
                assert t != version(c, k) and c("BR.CASDEL", k, t) == 0
            assert 0 < c("BR.PTTL", A) <= 600000 and 0 < c("BR.PTTL", KEYS[1]) <= 600000
            assert [read(c, k) for k in KEYS+[A, B]] == expected_data
        ctl("export", pd, again)
        assert again.read_bytes() == original
        assert separated()
        print("v6 -> v7, recovery, generations and 4 conditional receipts passed, rejected", count)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p10-") as folder:
        drill(Path(folder))
