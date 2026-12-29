"""Bounded-memory sharded snapshot constructor. Never write a large image twice at once."""
from hashlib import sha256
from pathlib import Path
from shutil import disk_usage
from struct import pack
from tempfile import TemporaryDirectory

from p36_limits import MIB, records
from p36_shards import validate, fails, InvalidSnapshot, run
from stack import tikv

FULL = 512*MIB
PART = 4*MIB
MAX = 1 << 20
SOURCE = pack(">QQ", 43, 8192)


def write(path, rows, *, limit=8192, bound=PART):
    folder = Path(str(path)+".parts")
    folder.mkdir()
    body, count, parts, total, size = bytearray(), 0, [], 0, 16
    def flush():
        nonlocal count
        ordinal = len(parts)
        data = b"BFPART01"+SOURCE+pack(">II", ordinal, count)+body
        (folder/f"{ordinal:04}.bfpart").write_bytes(data)
        parts.append(sha256(data).digest())
        body.clear()
        count = 0
    for k, v in rows:
        if count and (count == limit or 40+len(body)+len(k)+len(v)>bound):
            flush()
        body.extend(pack(">II", len(k),len(v)))
        body.extend(k)
        body.extend(v)
        size += 8+len(k)+len(v)
        count += 1
        total += 1
    if count:
        flush()
    data = b"BFSHARD1"+SOURCE+pack(">II",total,len(parts))+b"".join(parts)
    path.write_bytes(data+sha256(data).digest())
    return total, size, len(parts)


def negative(root):
    path = root/"oversize"
    rows = list(records(3))
    key, _ = rows[-1]
    rows[-1] = key, bytes(8+MIB+1)
    write(path, rows)
    fails(InvalidSnapshot, lambda: validate(path))
    run("verify", path, reject="invalid")
    print("P43 rejected oversized String in both readers")


def case(kind, n, pd):
    with TemporaryDirectory() as tmp:
        path = Path(tmp)/"test"
        if kind == "rows":
            result = write(path, records(n))
            assert result[0] == n
            ok = n <= MAX
        elif kind == "bytes":
            result = write(path, records(514, size=n-16))
            assert result[1] == n
            ok = n <= FULL
        elif kind == "part-rows":
            result = write(path, records(n), limit=n)
            assert result[2] == 1
            ok = n <= 8192
        elif kind == "part-bytes":
            result = write(path, records(6, size=n-32), bound=n)
            assert result[1]+16 == n and result[2] == 1
            ok = n <= PART
        else:
            assert kind == "artificial-parts"
            result = write(path, records(n), limit=1)
            assert result[2] == n
            ok = n <= 512
        if ok:
            assert validate(path) == result[0]
            assert run("verify", path) == f"verified file records={result[0]}"
        else:
            fails(InvalidSnapshot, lambda: validate(path))
            before = run("recovery-status", pd)
            run("import", pd, path, reject="")
            assert run("recovery-status", pd) == before
            assert run(pd,903,"check",1,1).endswith("records=0 retired=0")
        print("P43 limit", kind, n, "accepted" if ok else "rejected", *result)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        assert disk_usage(tmp).free >= 4 << 30
        negative(Path(tmp))
    with tikv() as pd:
        for kind, limit in (("part-rows",8192), ("part-bytes",PART), ("artificial-parts",512),
                            ("rows",MAX), ("bytes",FULL)):
            for delta in (-1,0,1):
                case(kind, limit+delta, pd)
