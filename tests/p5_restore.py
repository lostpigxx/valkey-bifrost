"""Offline upgrade of legacy data and fail-closed typed archives."""
import sys
from pathlib import Path
from struct import pack, unpack_from
from tempfile import TemporaryDirectory

from gate import control
from module import Client, valkey
from p5_hash import K, F
from receipts import token
from regions import split
from restore import ctl, reseal
from stack import tikv

OLD = b"{demo}legacy"
BLOB = bytes(range(256))*4096


def encode(rows, magic=b"BFRST002"):
    return reseal(magic + pack(">I", len(rows)) + b"".join(
        pack(">II", len(k), len(v)) + k + v for k, v in sorted(rows.items())))


def decode(data, magic=b"BFRST002"):
    rows = {}
    p = 12
    for _ in range(unpack_from(">I", data, 8)[0]):
        kl, vl = unpack_from(">II", data, p)
        p += 8
        rows[data[p:p+kl]] = data[p+kl:p+kl+vl]
        p += kl + vl
    assert p == len(data)-4 and encode(rows, magic) == data
    return rows


def damage(rows):
    header = next(k for k in rows if k[0] == 4)
    field = next(k for k in rows if k[0] == 5)
    receipt = next(k for k in rows if k[0] == 3)
    marker = b"\x02"+header[1:]
    yield encode(rows, b"BFRST001")
    for k in (header, field, marker):
        yield encode({a: b for a, b in rows.items() if a != k})
    for pos in (7, 19, 23):
        altered = bytearray(rows[header])
        altered[pos] ^= 1
        yield encode({**rows, header: bytes(altered)})
    yield encode({**rows, marker: b"BFH\x02"})
    yield encode({**rows, receipt: rows[receipt]+b"!"})
    offset = 5 + int.from_bytes(field[3:5], "big")
    for gen in (0, 1, 2**64-1):
        bad = field[:offset] + pack(">Q", gen) + field[offset+8:]
        yield encode({**rows, bad: rows[field]})


def drill(folder):
    old, file, broken, empty, fresh = [folder/name for name in ("v1", "v2", "bad", "empty", "fresh")]
    # Pre-stripe root and untyped binary String in the original format.
    slot = pack(">H", 903)
    old.write_bytes(encode({b"\x01"+slot: pack(">QQQ", 1, 1, 1),
                            b"\x02"+slot+OLD: pack(">Q", 0)+b"BFH\x01"}, b"BFRST001"))
    rid = token(600000)
    with tikv() as source:
        separated = split(source)
        assert ctl("import", source, old) == "restored records=2"
        ctl("verify", source, old)
        with valkey(f"pd_endpoints={source}") as port, Client(port) as c:
            assert c("BR.GET", OLD) == b"BFH\x01" and c("BR.TYPE", OLD) == "string"
            # More than one scan page of retired fields must not hide live rows.
            assert c("BR.HSET", K, *(x for i in range(16) for x in (i, "obsolete"))) == 16
            assert c("BR.DEL", K) == 1
            assert c("BR.HSET", K, F, 1, "", b"", "large", BLOB) == 3
            assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 3
            assert c("BR.PEXPIRE", K, 600000) == 1
        state = ctl(source, 903, 1, 1, 7)
        assert "owner=7 epoch=2 revision=6" in state
        ctl("export", source, file)
        original = file.read_bytes()
        assert original.startswith(b"BFRST002") and b"obsolete" not in original
        rows = decode(original)
        assert sum(k[0] == 5 for k in rows) == 3
        assert ctl(source, 903, "sweep", 7, 2).endswith("fields_deleted=16")
        ctl("verify", source, file)
        assert separated()
    with tikv() as target:
        separated = split(target)
        ctl("export", target, empty)
        for i, data in enumerate(damage(rows), 1):
            broken.write_bytes(data)
            ctl("verify", broken, reject="invalid Bifrost record")
            ctl("import", target, broken, reject="invalid Bifrost record")
        assert ctl("verify", target, empty) == "verified target records=0"
        if "--lose-ack" in sys.argv:
            with control("lost_ack", "import", target, file) as (gate, proc):
                gate.resume()
                out, err = proc.communicate(timeout=30)
                assert proc.returncode != 0 and "UNKNOWN" in err and not out, (out, err)
        else:
            ctl("import", target, file)
        ctl("verify", target, file)
        assert ctl(target, 903) == state
        ctl("export", target, fresh)
        assert fresh.read_bytes() == original
        with valkey(f"pd_endpoints={target}", "owner=7", "epoch=2") as port, Client(port) as c:
            assert c("BR.GET", OLD) == b"BFH\x01"
            assert c("BR.HMGET", K, F, "", "large", "0") == [b"3", b"", BLOB, None]
            assert 0 < c("BR.PTTL", K) < 600000
            assert c("BR.HINCRBY", K, F, 2, "ID", rid) == 3
            assert c("BR.RESULT", K, rid) == 3
            assert c("BR.HINCRBY", K, F, 1) == 4
        assert separated()
        print(f"Legacy import, typed restore, 16 retired fields and {i} resealed corruptions passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-hash-") as folder:
        drill(Path(folder))
