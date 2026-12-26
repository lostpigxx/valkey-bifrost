"""Take a binary snapshot, destroy the source stack and restore to a new PD/TiKV."""
from pathlib import Path
import struct
import subprocess
from tempfile import TemporaryDirectory
import zlib

from module import Client, MODULE, valkey
from receipts import token
from regions import split
from stack import tikv

K = b"{demo}\0\xff"
BINARY = bytes(range(256))*4096


def ctl(*args, reject=None):
    p = subprocess.run([MODULE.parent/"bifrost-ctl", *map(str, args)],
                       capture_output=True, text=True, timeout=40)
    if reject is None:
        assert p.returncode == 0, (args, p.stderr)
    else:
        assert p.returncode != 0 and reject in p.stderr, (args, p)
    return p.stdout.strip()


def reseal(body):
    return body + struct.pack(">I", zlib.crc32(body))


def corruptions(original):
    body = original[:-4]
    yield original[:-1]
    yield original + b"x"
    yield original[:24] + bytes([original[24] ^ 1]) + original[25:]
    yield reseal(b"BADMAGIC" + body[8:])
    yield reseal(body[:12] + b"\xff"*4 + body[16:])
    yield reseal(body + b"extra")
    pos = 12
    records = []
    changed = False
    while pos < len(body):
        start = pos
        kl, vl = struct.unpack_from(">II", body, pos)
        pos += 8
        key = body[pos:pos+kl]
        value = pos + kl
        pos = value + vl
        records.append(body[start:pos])
        if key[:1] == b"\x01" and len(key) == 4 and not changed:
            altered = bytearray(body)
            altered[value+7] ^= 16  # valid checksum, stripe owner differs from root
            yield reseal(altered)
            changed = True
    assert pos == len(body) and changed
    yield reseal(body[:12] + records[0] + records[0] + b"".join(records[2:]))


def drill(folder):
    archive, empty, bad, fresh = [folder/name for name in ("data", "empty", "bad", "fresh")]
    with tikv() as source:
        separated = split(source)
        assert ctl("export", source, empty) == "exported records=0"
        rid = token(300000)
        with valkey(f"pd_endpoints={source}") as port, Client(port) as c:
            assert c("BR.MSET", K, BINARY, "{demo}empty", b"", "{demo}counter", 3) == "OK"
            assert c("BR.INCRBY", "{demo}counter", 4, "ID", rid) == 7
            assert c("BR.SET", "other", b"outside\0slot") == "OK"
            for i in range(70):
                assert c("BR.SET", f"{{demo}}x{i}", i) == "OK"
            assert c("BR.PEXPIRE", K, 300000) == 1
            assert c("BR.SET", "{demo}short", b"expires", "PX", 2000) == "OK"
            remaining = c("BR.PTTL", K)
        state = ctl(source, 903, 1, 1, 7)
        assert "owner=7 epoch=2" in state
        exported = ctl("export", source, archive)
        assert int(exported.split("=")[1]) > 128
        original = archive.read_bytes()
        assert BINARY in original
        assert "verified file" in ctl("verify", archive)
        assert "verified target" in ctl("verify", source, archive)
        ctl("export", source, archive, reject="create")
        assert archive.read_bytes() == original and separated()
        print("Source", exported, state, flush=True)

    with tikv() as target:
        separated = split(target)
        assert ctl("import", target, empty) == "restored records=0"
        for n, invalid in enumerate(corruptions(original), 1):
            bad.write_bytes(invalid)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", target, bad, reject="invalid Bifrost record")
        assert ctl("verify", target, empty) == "verified target records=0"
        print(n, "damaged inputs rejected, target remained empty", flush=True)
        ctl("import", target, archive)
        ctl("verify", target, archive)
        ctl("import", target, archive, reject="empty Bifrost namespace")
        assert ctl(target, 903) == state
        ctl("export", target, fresh)
        assert fresh.read_bytes() == original
        with valkey(f"pd_endpoints={target}") as port, Client(port) as c:
            assert c("BR.GET", K).startswith("-FENCED")
            assert c("BR.GET", "other") == b"outside\0slot"
        with valkey(f"pd_endpoints={target}", "owner=7", "epoch=2") as port, Client(port) as c:
            assert c("BR.MGET", K, "{demo}empty", "{demo}short") == [BINARY, b"", None]
            assert 0 < c("BR.PTTL", K) < remaining
            assert c("BR.RESULT", "{demo}counter", rid) == 7
            assert c("BR.INCRBY", "{demo}counter", 4, "ID", rid) == 7
            assert c("BR.GET", "{demo}counter") == b"7"
            assert c("BR.INCR", "{demo}counter") == 8
        ctl("verify", target, archive, reject="differs")
        assert separated()
        print("Fresh restore matched every byte, TTL, owner/epoch, revisions, receipt and subsequent write")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-restore-") as tmp:
        drill(Path(tmp))
