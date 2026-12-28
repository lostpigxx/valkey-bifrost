"""Real multi-file, multi-Region image. Hard kills, MVCC resume and warm service gating."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess

from gate import Gate, crash
from module import MODULE, Client, valkey
from p36_limits import MIB, Stamp, apply
from p14_client import fails
from bifrost_dataset import Isolated
from bifrost_shards import validate
from receipts import token
from regions import split
from stack import tikv, wait

X = b"{demo}counter"
BLOB = bytes(range(256))*4096


def run(*args, reject=None):
    result = subprocess.run([MODULE.parent/"bifrost-ctl", *map(str,args)], capture_output=True,
                            text=True, timeout=320)
    if reject is None:
        assert result.returncode == 0, (args, result.stderr)
    else:
        assert result.returncode == 1 and reject in result.stderr and not result.stdout, (args, result)
    return result.stdout.strip()


@contextmanager
def stopped(point, *args):
    with TemporaryDirectory() as tmp:
        g = Gate(tmp, point)
        with subprocess.Popen([MODULE.parent/"bifrost-ctl", *map(str,args)], env=g.env) as proc:
            try:
                wait((g.path/"reached").exists, proc, timeout=300)
                yield
            finally:
                if proc.poll() is None:
                    crash(proc)


def populate(c, rid):
    assert c("BR.INCRBY", X, 42, "ID", rid) == 42
    assert c("BR.HSET", "{demo}h", b"a", b"b") == 1
    assert c("BR.SADD", "{demo}s", b"x", b"y") == 2
    assert c("BR.ZADD", "{demo}z", 2, b"n") == 1
    assert c("BR.SET", "{demo}ttl", b"alive", "PX", 3600000) == "OK"
    marker = b"{bfq20:00ff}:dataset18"
    stamp = Stamp.fresh().encode()
    assert c(*apply((marker, c("BR.GETV", marker)[1], "SET", stamp)))[0] == 1
    for n in range(65):
        for offset in range(0, 1024, 16):
            args = [f"{n}.{i}" for i in range(offset, offset+16)]
            assert c("BR.RPUSH", f"{{demo}}list{n}", *args) == offset+16
    for n in range(66):
        assert c("BR.SET", f"{{demo}}blob{n}", BLOB) == "OK"
    return c("BR.GETV", X)[1], marker, stamp


def damage(path, later):
    directory = Path(str(path)+".parts")
    left, right, *rest = sorted(directory.glob("*.bf10"))
    assert len(rest) > 16 and sum(p.stat().st_size for p in directory.glob("*.bf10")) > 64*MIB
    original, other = left.read_bytes(), right.read_bytes()
    foreign = (Path(str(later)+".parts")/left.name).read_bytes()
    def reject():
        fails(Isolated, lambda: validate(path))
        run("verify", path, reject="invalid")
    for changed in (None, original[:-1], other, foreign):
        if changed is None:
            left.unlink()
        else:
            left.write_bytes(changed)
        reject()
        left.write_bytes(original)
    # Also replace the hashes and the outer checksum. Ordinal and snapshot
    # identity must be checked even when a digest is recomputed locally.
    header = path.read_bytes()
    for a, b in ((other, original), (original, original), (foreign, other)):
        left.write_bytes(a)
        right.write_bytes(b)
        body = header[:32]+sha256(a).digest()+sha256(b).digest()+header[96:-32]
        path.write_bytes(body+sha256(body).digest())
        reject()
    left.write_bytes(original)
    right.write_bytes(other)
    path.write_bytes(header)
    assert validate(path) > 65537
    print("P36 seven damaged inventories rejected", len(rest)+2, "shards")


def exercise(root):
    path, later = root/"first", root/"later"
    rid = token(7200000)
    with tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            stale, marker, stamp = populate(c, rid)
            before = c("BR.PTTL", "{demo}ttl")
            run("export", pd, root/"too-large", reject="exceeds")
            with stopped("export_part", "export-shards", pd, path):
                assert not path.exists()
                assert c("BR.MSET", X, 99, "{demo}blob65", b"after") == "OK"
            first = Path(str(path)+".parts")/"0000.bf10"
            inode = first.stat().st_ino
            exported = run("resume-export", pd, path)
            assert inode == first.stat().st_ino
            count = validate(path)
            assert exported == f"exported records={count}"
            assert run("verify", path) == f"verified file records={count}"
            run("verify", pd, path, reject="differs")
            run("export-shards", pd, later)
            damage(path, later)
            print("P36 snapshot", count, rid.hex(), "frozen 42 live 99")
    with tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port, Client(port) as c:
            assert c("BR.GET", X) is None
            with stopped("import_part", "import", pd, path):
                assert c("BR.GET", X).startswith("-ERR")
            run("import", pd, path, reject="invalid")
            run("resume-import", pd, later, reject="invalid")
            run("export", pd, root/"partial", reject="invalid")
            assert c("BR.INCR", X).startswith("-ERR")
            with stopped("import_validated", "resume-import", pd, path):
                assert c("BR.GET", X).startswith("-ERR")
            assert run("resume-import", pd, path) == f"restored records={count}"
            assert run("verify", pd, path) == f"verified target records={count}"
            run("resume-import", pd, path, reject="invalid")
            assert c("BR.GET", X) == b"42" and c("BR.GETV", X)[1] != stale
            assert c("BR.RESULT", X, rid, "WITHSTATUS") == [b"COMMITTED", 42]
            assert c("BR.CAS", X, stale, 77) == 0
            assert c("BR.GET", marker) == stamp
            assert c("BR.HGET", "{demo}h", "a") == b"b"
            assert sorted(c("BR.SMEMBERS", "{demo}s")) == [b"x", b"y"]
            assert c("BR.ZSCORE", "{demo}z", "n") == b"2"
            assert 0 < c("BR.PTTL", "{demo}ttl") < before
            for n in range(65):
                assert c("BR.LRANGE", f"{{demo}}list{n}", 0, -1) == [
                    f"{n}.{i}".encode() for i in range(1024)]
            for n in range(66):
                assert c("BR.GET", f"{{demo}}blob{n}") == BLOB
            print("P36 restored", count, rid.hex(), "committed 42, all five types and TTL")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
