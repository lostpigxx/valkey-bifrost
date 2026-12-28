"""Independent, bounded-memory V10 constructor. Never write a large image twice at once."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from shutil import disk_usage
from struct import pack
from tempfile import TemporaryDirectory
import subprocess

from module import ROOT
from p40_baseline import BASE
from p36_shards import validate, fails, Isolated, run, MIB
from stack import tikv

FULL = 512*MIB
PART = 4*MIB
MAX = 1 << 20
SOURCE = pack(">QQ", 43, 8192)
ROOT_KEY = pack(">BH", 1, 903)
PREFIX = pack(">BH", 2, 903)+b"{demo}limit"
BASE_SIZE = 8+len(PREFIX)+4+8


def records(n, extra=0, *, oversize=False):
    yield ROOT_KEY, pack(">QQQ", 1, 1, n)
    for i in range(n-1):
        value = min(MIB+int(oversize), extra)
        extra -= value
        yield PREFIX+pack(">I",i), bytes(8+value)
    assert extra == 0


def write(path, rows, *, limit=8192, bound=PART):
    folder = Path(str(path)+".parts")
    folder.mkdir()
    body, count, parts, total, size = bytearray(), 0, [], 0, 16
    def flush():
        nonlocal count
        ordinal = len(parts)
        data = b"BFPART10"+SOURCE+pack(">II", ordinal, count)+body
        (folder/f"{ordinal:04}.bf10").write_bytes(data)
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
    data = b"BFRST010"+SOURCE+pack(">II",total,len(parts))+b"".join(parts)
    path.write_bytes(data+sha256(data).digest())
    return total, size, len(parts)


def negative(root):
    file = root/"legacy.py"
    file.write_bytes(subprocess.check_output(["git", "--no-lazy-fetch", "show",
                      BASE+":clients/python/bifrost_shards.py"], cwd=ROOT))
    spec = spec_from_file_location("legacy_shards", file)
    old = module_from_spec(spec)
    spec.loader.exec_module(old)
    path = root/"oversize"
    write(path, records(2, MIB+1, oversize=True))
    assert old.validate(path) == 2
    run("verify", path, reject="invalid")
    print("P43 negative legacy inventory accepted String 1048577 Rust rejected")
    return path


def case(kind, n, pd):
    with TemporaryDirectory() as tmp:
        path = Path(tmp)/"test"
        if kind == "rows":
            result = write(path, records(n))
            assert result[0] == n
            ok = n <= MAX
        elif kind == "bytes":
            result = write(path, records(513, n-16-35-512*BASE_SIZE))
            assert result[1] == n
            ok = n <= FULL
        elif kind == "part-rows":
            result = write(path, records(n), limit=n)
            assert result[2] == 1
            ok = n <= 8192
        elif kind == "part-bytes":
            result = write(path, records(5, n-32-35-4*BASE_SIZE), bound=n)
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
            fails(Isolated, lambda: validate(path))
            before = run("recovery-status", pd)
            run("import", pd, path, reject="")
            assert run("recovery-status", pd) == before
            assert run(pd,903,"check",1,1).endswith("records=0 retired=0")
        print("P43 limit", kind, n, "accepted" if ok else "rejected", *result)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        assert disk_usage(tmp).free >= 4 << 30
        bad = negative(Path(tmp))
        fails(Isolated, lambda: validate(bad))
    with tikv() as pd:
        for kind, limit in (("part-rows",8192), ("part-bytes",PART), ("artificial-parts",512),
                            ("rows",MAX), ("bytes",FULL)):
            for delta in (-1,0,1):
                case(kind, limit+delta, pd)
