"""Validate legacy protected keys and reject damaged V9 snapshots without Relay."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p5_restore import decode, encode
from p20_commands import reject, apply
from bifrost_dataset import Stamp
from restore import ctl
from stack import tikv

V9 = b"BFRST009"


def damaged(rows, marker):
    key = next(k for k in rows if k[0] == 2 and k[3:] == marker)
    v = rows[key]
    stamp = Stamp.parse(v[8:])
    assert stamp.revision >= 1
    yield encode(rows, b"BFRST008")
    yield encode({k: v for k, v in rows.items() if k != key}, V9)
    for wrong in [v[:-1], v+b"x", v[:7]+b"\x01"+v[8:], v[:8]+b"BROKEN",
                  v[:8]+Stamp.fresh().encode(), v[:8]+replace(stamp, revision=stamp.revision-1).encode(),
                  v[:8]+replace(stamp, nonce=bytes(16)).encode()]:
        yield encode({**rows, key: wrong}, V9)


def check(root):
    file, bad, empty = [root/x for x in ("snapshot", "damaged", "empty")]
    marker, key = b"{bfq20:00ff}:dataset18", b"{bfq20:00ff}:data:01"
    stamp = Stamp.fresh()
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as c:
        assert c(*apply((marker, c("BR.GETV", marker)[1], "SET", stamp.encode())))[0] == 1
        next_stamp = stamp.advance()
        assert c(*apply((key, c("BR.GETV", key)[1], "SET", b"10"),
                        (marker, c("BR.GETV", marker)[1], "SET", next_stamp.encode())))[0] == 1
        ctl("export", pd, file)
        ctl("verify", pd, file)
        rows = decode(file.read_bytes(), V9)
    with tikv() as pd:
        ctl("export", pd, empty)
        for count, data in enumerate(damaged(rows, marker), 1):
            bad.write_bytes(data)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert count == 9
        assert ctl("verify", pd, empty) == "verified target records=0"
        ctl("import", pd, file)
        ctl("verify", pd, file)
        with valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
            assert peer("BR.MGET", key, marker) == [b"10", next_stamp.encode()]
            reject(peer, ("BR.SET", key, 999))
            reject(peer, ("BR.PEXPIRE", marker, 1))
    print("P20 rejected nine damaged V9 archives and preserved protected keys")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        check(Path(tmp))
