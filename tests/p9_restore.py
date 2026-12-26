"""v5 to v6, absolute TTL, ordered key receipts and fail-closed import."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import control
from module import Client, valkey
from p5_restore import decode, encode
from p9_keys import A, B, F, SEED, KEYS, put, read
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

V5, V6 = b"BFRST005", b"BFRST006"
C = b"{demo}c"


def damaged(rows):
    yield encode(rows, V5)
    for k, v in rows.items():
        if k[0] != 3 or v[16:18] != bytes([255, 252]):
            continue
        for wrong in (v[:-1], v+b"x", bytes(8)+v[8:], v[:8]+bytes([127])*8+v[16:],
                      v[:18]+b"X"+v[19:], v[:19]+bytes([255])*4+v[23:],
                      v.replace(b"{demo}", b"{evil}", 1)):
            assert wrong != v
            yield encode({**rows, k: wrong}, V6)
        if v[18] in (0, 1):
            yield encode({**rows, k: v[:23]+C+v[23+len(A):]}, V6)


def drill(tmp):
    old, backup, bad, again = [tmp/x for x in ("old", "backup", "bad", "again")]
    rid = token(900000)
    ops = [(("BR.MSETNXID", rid+b"0", A, F, B, b"", A, b"last"), 1),
           (("BR.DELID", rid+b"1", A, B, A), 2),
           (("BR.COPY", A, B, "ID", rid+b"2"), 0),
           (("BR.COPY", A, B, "REPLACE", "ID", rid+b"3"), 1),
           (("BR.RENAMENX", A, B, "ID", rid+b"4"), 0),
           (("BR.RENAME", A, B, "ID", rid+b"5"), "OK")]
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            for name, kind in zip(KEYS, SEED):
                put(c, name, kind)
            assert c("BR.LPOP", A, "ID", rid) is None
        ctl("export", pd, old)
        assert old.read_bytes().startswith(V5)
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, old)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            for i, (cmd, expected) in enumerate(ops):
                if i == 3:
                    put(c, A, "zset")
                    assert c("BR.PEXPIRE", A, 600000) == 1
                    put(c, B, "list")
                assert c(*cmd) == expected
            put(c, A, "hash")
            expected_data = [read(c, k) for k in KEYS+[A, B]]
            state = ctl(pd, 903, 1, 1, 7)
        ctl("export", pd, backup)
        original = backup.read_bytes()
        rows = decode(original, V6)
        assert sum(k[0] == 3 for k in rows) == 7
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=15")
        assert ctl(pd, 903, "sweep", 7, 2).endswith("fields_deleted=15")
        ctl("verify", pd, backup)
        assert separated()
    with tikv() as pd:
        separated = split(pd)
        for count, raw in enumerate(damaged(rows), 1):
            bad.write_bytes(raw)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert count == 45
        assert ctl(pd, 903, "check", 1, 1).endswith("records=0 retired=0")
        with control("lost_ack", "import", pd, backup) as (gate, proc):
            gate.resume()
            out, err = proc.communicate(timeout=40)
            assert proc.returncode and "UNKNOWN" in err and not out
        ctl("verify", pd, backup)
        assert ctl(pd, 903) == state
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=0")
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Client(port) as c:
            assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"COMMITTED", None]
            for i, (cmd, expected) in enumerate(ops):
                ident = rid+str(i).encode()
                assert c("BR.RESULT", A, ident, "WITHSTATUS") == [b"COMMITTED", expected]
                assert c(*cmd) == expected
            assert 0 < c("BR.PTTL", B) <= 600000
            assert [read(c, k) for k in KEYS+[A, B]] == expected_data
            ctl("export", pd, again)
            assert again.read_bytes() == original
            assert c("BR.DEL", *KEYS, A, B) == 7
            ctl("export", pd, again.with_suffix(".only"))
            assert again.with_suffix(".only").read_bytes().startswith(V6)
        assert separated()
        print("Five types, v5 -> v6, lost import reply and 6 key receipts passed, damaged inputs rejected", count)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p9-") as folder:
        drill(Path(folder))
