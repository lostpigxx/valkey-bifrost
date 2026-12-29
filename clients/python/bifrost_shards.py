"""Check BFSHARD1 file membership before recovery. Use bifrost-ctl for logical validation."""
from hashlib import sha256
from pathlib import Path
from struct import unpack_from

MAGIC = b"BFSHARD1"


class InvalidSnapshot(ValueError):
    """The manifest or its parts failed structural validation."""


def validate(path):
    path = Path(path)
    folder = Path(str(path)+".parts")
    with path.open("rb") as src:
        data = src.read(64+32*512+1)
    if (path.is_symlink() or not folder.is_dir()
            or not 64 <= len(data) <= 64+32*512 or data[:8] != MAGIC
            or sha256(data[:-32]).digest() != data[-32:] or folder.is_symlink()):
        raise InvalidSnapshot("invalid shard manifest")
    cluster, version, count, parts = unpack_from(">QQII", data, 8)
    if not cluster or not version or count > 1 << 20 or len(data) != 64+32*parts:
        raise InvalidSnapshot("invalid shard inventory")
    total, size, last = 0, 16, b""
    for i in range(parts):
        file = folder/f"{i:04}.bfpart"
        if file.is_symlink() or not file.is_file():
            raise InvalidSnapshot("missing shard")
        with file.open("rb") as src:
            body = src.read((4 << 20)+1)
        if (not 32 <= len(body) <= 4 << 20 or body[:8] != b"BFPART01"
                or body[8:24] != data[8:24]
                or sha256(body).digest() != data[32+i*32:64+i*32]):
            raise InvalidSnapshot("corrupt or foreign shard")
        ordinal, n = unpack_from(">II", body, 24)
        if ordinal != i or not 1 <= n <= 8192:
            raise InvalidSnapshot("invalid shard order or count")
        total += n
        size += len(body)-32
        if total > count or size > 512 << 20:
            raise InvalidSnapshot("shard budget exceeded")
        at = 32
        for _ in range(n):
            if at+8 > len(body):
                raise InvalidSnapshot("missing shard record")
            k, v = unpack_from(">II", body, at)
            name = body[at+8:at+8+k]
            at += 8+k+v
            if at > len(body) or name <= last:
                raise InvalidSnapshot("out of order or truncated shard record")
            # 02 is either an encoded String (8-byte TTL + payload) or a
            # smaller collection marker. Receipt limits are format-specific.
            if name[:1] == b"\x02" and (k > 4096+3 or v > (1 << 20)+8):
                raise InvalidSnapshot("oversized data record")
            last = name
        if at != len(body):
            raise InvalidSnapshot("trailing shard bytes")
    if total != count:
        raise InvalidSnapshot("incomplete sharded snapshot")
    return count
