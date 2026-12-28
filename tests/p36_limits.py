"""Precisely size valid portable V9 images. Header, lengths and CRC count as bytes."""
from pathlib import Path
from struct import pack, unpack_from
from tempfile import TemporaryDirectory

from module import Client, valkey
from p20_commands import apply, Stamp
from restore import ctl, reseal
from stack import tikv

MIB = 1024*1024


def rows(data):
    assert data[:8] == b"BFRST009"
    n, = unpack_from(">I", data, 8)
    offset = 12
    result = {}
    for _ in range(n):
        k, v = unpack_from(">II", data, offset)
        offset += 8
        result[data[offset:offset+k]] = data[offset+k:offset+k+v]
        offset += k+v
    assert offset+4 == len(data) and len(result) == n
    return result


def image(template, count, size=None):
    records = template.copy()
    # A separate valid legacy root with a nonzero inherited stripe revision.
    records[pack(">BH", 1, 903)] = pack(">QQQ", 1, 1, count)
    names = [pack(">BH", 2, 903)+b"{demo}p36"+pack(">I", i) for i in range(count-len(records))]
    records.update(dict.fromkeys(names, bytes(8)))
    if size is not None:
        extra = size - 16 - sum(8+len(k)+len(v) for k, v in records.items())
        for name in names:
            length = min(MIB, extra)
            records[name] += bytes(length)
            extra -= length
        assert extra == 0
    raw = reseal(b"BFRST009"+pack(">I", count)+b"".join(
        pack(">II", len(k), len(v))+k+v for k, v in sorted(records.items())))
    assert len(records) == count and len(raw) == (size or len(raw))
    return raw


def exercise(root):
    path = root/"v9"
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        key = b"{bfq20:00ff}:dataset18"
        assert c(*apply((key, c("BR.GETV", key)[1], "SET", Stamp.fresh().encode())))[0] == 1
        ctl("export", pd, path)
        template = rows(path.read_bytes())
    for n in (65535, 65536, 65537, 90000):
        path.write_bytes(image(template, n))
        if n <= 65536:
            assert ctl("verify", path) == f"verified file records={n}"
        else:
            ctl("verify", path, reject="exceeds")
        print("P36 V9 rows", n, "accepted" if n <= 65536 else "rejected")
    for delta in (-1, 0, 1):
        size = 64*MIB+delta
        path.write_bytes(image(template, 80, size))
        if delta <= 0:
            assert ctl("verify", path) == "verified file records=80"
        else:
            ctl("verify", path, reject="exceeds")
        print("P36 V9 bytes", size, "accepted" if delta <= 0 else "rejected")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
