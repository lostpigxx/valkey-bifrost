"""A v2 upgrade, v3 backup, adversarial CRC-valid input and a fresh restore."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import blocked, control
from module import Client, valkey
from p5_restore import decode, encode
from p6_set import A, B, K, F
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait

V3 = b"BFRST003"
HASH = b"{demo}h"
STR = b"{demo}s"


def damaged(rows):
    head = next(k for k in rows if k[0] == 4 and k[3:] == B)
    marker = b"\x02"+head[1:]
    member = next(k for k in rows if k[0] == 5 and k[5:5+len(B)] == B)
    receipt = next(k for k, v in rows.items() if k[0] == 3 and v[16:18] == b"\xff\xff" and v[15] == 1)
    yield encode(rows)
    for k in (head, marker, member):
        yield encode({key: v for key, v in rows.items() if key != k}, V3)
    for k, value in [(head, rows[head][1:]), (marker, b"BFH\x01"), (member, b"!"),
                     (receipt, rows[receipt][:-1]), (receipt, rows[receipt]+b"!"),
                     (receipt, rows[receipt].replace(B, b"{evil}b")),
                     (receipt, rows[receipt][:15]+b"\x02"+rows[receipt][16:])]:
        yield encode({**rows, k: value}, V3)
    for pos in (8, 20, 24):
        invalid = bytearray(rows[head])
        invalid[pos] ^= 1
        yield encode({**rows, head: bytes(invalid)}, V3)
    offset = 5+len(B)
    bad = member[:offset]+bytes(8)+member[offset+8:]
    yield encode({**rows, bad: b""}, V3)


def drill(folder):
    old, backup, empty, bad, fresh = [folder/n for n in ("old", "backup", "empty", "bad", "fresh")]
    zero, rid = token(600000)+b"0", token(600000)+b"1"
    command = ("BR.SMOVE", A, B, F, "ID", rid)
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.SET", STR, b"BFS\x01") == "OK"
            assert c("BR.HSET", HASH, F, "hash") == 1
        ctl("export", pd, old)
        assert old.read_bytes().startswith(b"BFRST002")
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, old)
        ctl("verify", pd, old)
        with valkey(f"pd_endpoints={pd}", "cache_entries=8") as port, Client(port) as c:
            short = token(700)
            assert c("BR.SMOVE", K, B, "", "ID", short) == 0
            wait(lambda: str(c("BR.RESULT", K, short)).startswith("-IDEXPIRED"))
            assert ctl(pd, 903, "sweep", 1, 1).endswith("receipts_deleted=1")
            assert c("BR.SMOVE", A, B, F, "ID", zero) == 0
            ctl("export", pd, fresh)
            assert fresh.read_bytes().startswith(V3)  # Only a receipt, no live Set.
            assert c("BR.SADD", B, "obsolete") == 1 and c("BR.DEL", B) == 1
            assert c("BR.SADD", A, F, "keep") == c("BR.SADD", B, "", b"x"*1024) == 2
            assert c("BR.PEXPIRE", B, 600000) == 1
            assert c(*command) == 1
            assert c("BR.SISMEMBER", B, F) == c("BR.SISMEMBER", B, F) == 1
            with blocked(pd, "locking", ("BR.SMOVE", B, A, F)) as (gate, _, writer):
                state = ctl(pd, 903, 1, 1, 7)
                assert "owner=7 epoch=2" in state
                gate.resume()
                assert writer.read().startswith("-FENCED")
            with valkey(f"pd_endpoints={pd}") as p, Client(p) as stale:
                for reader in (c, stale):
                    for op in [("BR.SISMEMBER", B, F), ("BR.SSCAN", A, 0),
                               ("BR.SUNION", A, B), ("BR.SDIFFSTORE", K, A, B),
                               ("BR.RESULT", A, rid), command]:
                        assert reader(*op).startswith("-FENCED"), op
        ctl("export", pd, backup)
        original = backup.read_bytes()
        assert original.startswith(V3) and b"obsolete" not in original
        rows = decode(original, V3)
        assert ctl(pd, 903, "sweep", 7, 2).endswith("fields_deleted=1")
        ctl("verify", pd, backup)
        assert separated()
    with tikv() as pd:
        separated = split(pd)
        ctl("export", pd, empty)
        for count, raw in enumerate(damaged(rows), 1):
            assert raw != original
            bad.write_bytes(raw)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert ctl("verify", pd, empty) == "verified target records=0"
        with control("lost_ack", "import", pd, backup) as (gate, proc):
            gate.resume()
            out, err = proc.communicate(timeout=35)
            assert proc.returncode != 0 and "UNKNOWN" in err and not out
        ctl("verify", pd, backup)
        assert ctl(pd, 903) == state
        restored = folder/"restored"
        ctl("export", pd, restored)
        assert restored.read_bytes() == original
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Client(port) as c:
            assert c("BR.GET", STR) == b"BFS\x01" and c("BR.HGET", HASH, F) == b"hash"
            assert c("BR.SMEMBERS", A) == [b"keep"]
            assert set(c("BR.SMEMBERS", B)) == {F, b"", b"x"*1024}
            assert 0 < c("BR.PTTL", B) <= 600000
            assert c(*command) == c("BR.RESULT", A, rid) == 1
            assert c("BR.RESULT", A, zero) == c("BR.SMOVE", A, B, F, "ID", zero) == 0
            assert ctl(pd, 903) == state
            assert c("BR.SMOVE", B, A, F) == 1 and c(*command) == 1
            assert c("BR.SISMEMBER", A, F) == 1 and c("BR.SISMEMBER", B, F) == 0
        assert separated()
        print(f"Set handoff, v2 upgrade, v3 recovery, {count} resealed corruptions passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-set-") as tmp:
        drill(Path(tmp))
