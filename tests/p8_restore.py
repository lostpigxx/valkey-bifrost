"""v4 upgrade, five types, all List reply shapes and loss of import acknowledgement."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import control
from module import Client, valkey
from p5_restore import decode, encode
from p8_list import A, K, F, contents
from receipts import token
from regions import split
from restore import ctl
from stack import tikv

V5 = b"BFRST005"
S, H, Z, T = [b"{demo}"+v for v in (b"s", b"h", b"z", b"t")]


def damaged(rows):
    head = next(k for k in rows if k[0] == 4 and k[3:] == K)
    marker = b"\x02"+head[1:]
    root = b"\x01"+head[1:3]
    pos = next(k for k in rows if k[0] == 7 and k.endswith(bytes(4)))
    replies = [k for k, v in rows.items() if k[0] == 3 and v[16:18] == b"\xff\xfd"]
    move = next(k for k in replies if rows[k][18] >= 6)
    yield encode(rows, b"BFRST004")
    for k in (head, marker, pos, root):
        yield encode({r: v for r, v in rows.items() if r != k}, V5)
    for k, v in [(head, rows[head][1:]), (marker, b"BFS\x01"), (pos, b"x"*1025),
                 (pos+b"?", b""), (b"\x05"+pos[1:], b""),
                 (move, rows[move].replace(A, b"{evil}a"))]:
        yield encode({**rows, k: v}, V5)
    for offset in (8, 20, 24):
        bad = bytearray(rows[head])
        bad[offset] ^= 1
        yield encode({**rows, head: bytes(bad)}, V5)
    rest = {k: v for k, v in rows.items() if k != pos}
    for bad in [pos[:-1], pos[:-4]+nbytes(9), pos[:-4]+nbytes(1024),
                pos[:-12]+bytes(12), pos[:-12]+b"\xff"*8+bytes(4)]:
        yield encode({**rest, bad: rows[pos]}, V5)
    for k in replies:
        r = rows[k]
        for bad in [r[:-1], r+b"!", r[:18]+b"\xff"+r[19:], r[:8]+b"\x7f"*8+r[16:]]:
            yield encode({**rows, k: bad}, V5)


def nbytes(n):
    return n.to_bytes(4, "big")


def drill(folder):
    old, backup, bad, again = [folder/n for n in ("old", "backup", "bad", "again")]
    rid = token(600000)
    commands = [
        (("BR.LPOP", K, "ID", rid+b"0"), None),
        (("BR.RPUSHID", K, rid+b"1", F, "", F, b"x"*1024, "", F), 6),
        (("BR.RPOP", K, 2, "ID", rid+b"2"), [F, b""]),
        (("BR.LMOVE", K, A, "LEFT", "LEFT", "ID", rid+b"3"), F),
        (("BR.RPOP", K, 0, "ID", rid+b"4"), []),
    ]
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.SET", S, b"BFL\x01") == "OK"
            assert c("BR.HSET", H, F, b"") == c("BR.SADD", T, F) == 1
            assert c("BR.ZADD", Z, 1.5, F) == 1
        ctl("export", pd, old)
        assert old.read_bytes().startswith(b"BFRST004")
    with tikv() as pd:
        separated = split(pd)
        ctl("import", pd, old)
        ctl("verify", pd, old)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.RPUSH", K, "obsolete", "") == 2 and c("BR.DEL", K) == 1
            for cmd, expected in commands:
                assert c(*cmd) == expected
            assert c("BR.PEXPIRE", K, 600000) == 1
            assert c("BR.RPUSH", K, F, F) == 5
            assert c("BR.DEL", A) == 1
            state = ctl(pd, 903, 1, 1, 7)
        ctl(pd, 903, "check", 1, 1, reject="FENCED")
        assert ctl(pd, 903, "check", 7, 2).endswith("retired=3")
        ctl("export", pd, backup)
        original = backup.read_bytes()
        rows = decode(original, V5)
        assert b"obsolete" not in original and sum(k[0] == 7 for k in rows) == 5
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
            assert c("BR.GET", S) == b"BFL\x01" and c("BR.HGET", H, F) == b""
            assert c("BR.SISMEMBER", T, F) == 1 and c("BR.ZSCORE", Z, F) == b"1.5"
            for i, (cmd, expected) in enumerate(commands):
                assert c("BR.RESULT", K, rid+str(i).encode(), "WITHSTATUS") == [b"COMMITTED", expected]
                assert c(*cmd) == expected
            assert contents(c) == [b"", F, b"x"*1024, F, F]
            assert contents(c, A) == [] and 0 < c("BR.PTTL", K) <= 600000
            ctl("export", pd, again)
            assert again.read_bytes() == original
            assert c("BR.DEL", K) == 1
            ctl("export", pd, folder/"receipt")
            assert (folder/"receipt").read_bytes().startswith(V5)
        assert separated()
        print("Five types v4 -> v5 and receipt restore passed, corrupt archives rejected", count)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p8-") as tmp:
        drill(Path(tmp))
