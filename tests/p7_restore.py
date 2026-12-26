"""Offline v3 -> v4 drill and independent snapshot consistency checks."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import control
from module import Client, valkey
from p5_restore import decode, encode
from p6_set import A, B, K, F
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

V4 = b"BFRST004"


def damaged(rows):
    head = next(k for k in rows if k[0] == 4 and k[3:] == K)
    marker = b"\x02"+head[1:]
    index = next(k for k in rows if k[0] == 6)
    offset = 13+len(K)
    member = b"\x05"+index[1:offset]+index[offset+8:]
    receipt = next(k for k, v in rows.items() if k[0] == 3 and v[16:18] == b"\xff\xfe")
    root = b"\x01"+head[1:3]
    yield encode(rows, b"BFRST003")
    for k in (head, marker, member, index, root):
        yield encode({key: v for key, v in rows.items() if key != k}, V4)
    for k, value in [(head, rows[head][:-1]), (marker, b"BFS\x01"), (member, b"\xff"*8),
                     (member, b"\x80"+bytes(7)), (index, b"!"), (index+b"?", b""),
                     (receipt, rows[receipt][:-1]), (receipt, rows[receipt]+b"!"),
                     (receipt, b"\xff"*8+rows[receipt][8:]),
                     (receipt, rows[receipt][:8]+bytes(8)+rows[receipt][16:])]:
        yield encode({**rows, k: value}, V4)
    for pos in (8, 20, 24):
        invalid = bytearray(rows[head])
        invalid[pos] ^= 1
        yield encode({**rows, head: bytes(invalid)}, V4)
    for pos in (offset-1, offset, offset+7):
        invalid = bytearray(index)
        invalid[pos] ^= 1
        yield encode({**rows, bytes(invalid): b""}, V4)


def drill(folder):
    old, backup, bad = [folder/n for n in ("old", "backup", "bad")]
    rid = token(600000)
    command = ("BR.ZINCRBY", K, ".5", F, "ID", rid)
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.SET", A, b"BFZ\x01") == "OK"
            assert c("BR.HSET", B, F, "hash") == c("BR.SADD", K, "retire") == 1
        ctl("export", pd, old)
        assert old.read_bytes().startswith(b"BFRST003")
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, old)
        ctl("verify", pd, old)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.DEL", K) == 1 and c("BR.ZADD", K, 2, "obsolete") == 1
            assert c("BR.DEL", K) == 1
            assert c("BR.ZADD", K, "-inf", "", 2, F, "+inf", b"x"*1024) == 3
            assert c("BR.PEXPIRE", K, 600000) == 1 and c(*command) == b"2.5"
            assert c("BR.SADD", b"{demo}s", F) == 1
            state = ctl(pd, 903, 1, 1, 7)
            assert c("BR.RESULT", K, rid).startswith("-FENCED")
            assert c(*command).startswith("-FENCED")
        ctl(pd, 903, "check", 1, 1, reject="FENCED")
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=3")
        assert ctl(pd, 903) == state
        ctl("export", pd, backup)
        original = backup.read_bytes()
        rows = decode(original, V4)
        assert b"obsolete" not in original and sum(k[0] == 6 for k in rows) == 3
        assert ctl(pd, 903, "sweep", 7, 2).endswith("fields_deleted=3")
        assert ctl(pd, 903, "check", 7, 2) == f"slot=903 checked records={len(rows)} retired=0"
        ctl("verify", pd, backup)
        assert separated()
    with tikv() as pd:
        separated = split(pd)
        for count, raw in enumerate(damaged(rows), 1):
            assert raw != original
            bad.write_bytes(raw)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert ctl(pd, 903, "check", 1, 1).endswith("records=0 retired=0")
        with control("lost_ack", "import", pd, backup) as (gate, proc):
            gate.resume()
            out, err = proc.communicate(timeout=40)
            assert proc.returncode != 0 and "UNKNOWN" in err and not out
        ctl("verify", pd, backup)
        assert ctl(pd, 903) == state
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=0")
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as port, Client(port) as c:
            assert c("BR.GET", A) == b"BFZ\x01" and c("BR.HGET", B, F) == b"hash"
            assert c("BR.SISMEMBER", b"{demo}s", F) == 1
            assert c("BR.ZRANGE", K, 0, -1, "WITHSCORES") == [b"", b"-inf", F, b"2.5", b"x"*1024, b"inf"]
            assert 0 < c("BR.PTTL", K) <= 600000
            assert c("BR.RESULT", K, rid) == c(*command) == b"2.5"
            assert c("BR.ZINCRBY", K, 1, F, "ID", rid).startswith("-IDCONFLICT")
            ctl("export", pd, folder/"again")
            assert (folder/"again").read_bytes() == original
            assert c("BR.DEL", K) == 1
            ctl("export", pd, folder/"receipt")
            assert (folder/"receipt").read_bytes().startswith(V4)
        assert separated()
        print("v3 -> v4 mixed restore passed, CRC-valid corrupt archives rejected", count)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p7-") as tmp:
        drill(Path(tmp))
