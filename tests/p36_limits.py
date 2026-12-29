"""Exact single-file limits, including framing, authority metadata and checksums."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from p5_restore import encode
from p6_revision import stripe
from restore import ctl

MIB = 1024*1024
ROOT = pack(">BH", 1, 903)
PREFIX = b"{demo}limit"


def records(n, *, size=None):
    """Build n physical rows, optionally sized before the file or part framing."""
    assert n >= 3
    authority = [(ROOT, pack(">QQ", 1, 1)),
                 (ROOT+b"\x00", pack(">QQQ", 1, 1, n-2))]
    yield from authority
    fixed = sum(8+len(k)+len(v) for k, v in authority)
    # Each String has two lengths, the physical prefix, a fixed-width name and a deadline.
    fixed += (n-2)*(8+3+len(PREFIX)+4+1+8)
    extra = 0 if size is None else size-fixed
    assert extra >= 0
    for i in range(n-2):
        name = PREFIX+pack(">I", i)
        # The last byte cancels the running stripe hash so all keys use stripe zero.
        key = pack(">BH", 2, 903)+name+bytes([stripe(name)])
        value = min(MIB, extra)
        extra -= value
        yield key, bytes(8+value)
    assert extra == 0


def image(count, size=None):
    raw = encode(dict(records(count, size=None if size is None else size-16)))
    assert size is None or len(raw) == size
    return raw


def exercise(root):
    path = root/"snapshot"
    for n in (65535, 65536, 65537, 90000):
        path.write_bytes(image(n))
        if n <= 65536:
            assert ctl("verify", path) == f"verified file records={n}"
        else:
            ctl("verify", path, reject="exceeds")
        print("P36 snapshot rows", n, "accepted" if n <= 65536 else "rejected")
    for delta in (-1, 0, 1):
        size = 64*MIB+delta
        path.write_bytes(image(80, size))
        if delta <= 0:
            assert ctl("verify", path) == "verified file records=80"
        else:
            ctl("verify", path, reject="exceeds")
        print("P36 snapshot bytes", size, "accepted" if delta <= 0 else "rejected")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
