"""Snapshot invalidation, limited child file size, physical separation and logical corruption."""
from pathlib import Path
from tempfile import TemporaryDirectory
import resource
import select
import signal
import subprocess
import sys

from gate import control
from module import MODULE, Client, valkey
from p5_restore import decode
from p43_capacity import write
from p36_shards import X, BLOB, stopped, run
from receipts import token
from regions import split
from stack import tikv


def gc(root):
    first, second = root/"during", root/"interrupted"
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        for i in range(6):
            assert c("BR.SET", f"{{demo}}data{i}", BLOB) == "OK"
        with stopped("export_part", "export-shards", pd, second):
            assert not second.exists()
        with control("export_page", "export-shards", pd, first) as (gate, proc):
            print(pd, flush=True)
            assert select.select([sys.stdin], [], [], 60)[0] and input() == "advanced"
            gate.resume()
            out, err = proc.communicate(timeout=60)
            assert proc.returncode == 1 and "snapshot expired" in err and not out, (out,err)
        run("resume-export", pd, second, reject="snapshot expired")
        assert not first.exists() and not second.exists()
        path = root/"fresh"
        run("export-shards", pd, path)
        run("verify", pd, path)
        print("P43 GC scan and resume expired fresh verified", flush=True)


def limited(pd, path):
    # Restrict only the child. No filesystem-wide fault or host configuration.
    proc = subprocess.run([sys.executable, __file__, "limited", pd, path],
                          timeout=60, capture_output=True)
    assert proc.returncode != 0 and not path.exists() and not proc.stdout, proc
    folder = Path(str(path)+".parts")
    assert (folder/"source").is_file()
    partial, = folder.glob("*.building-*")
    assert 0 < partial.stat().st_size <= 65536
    run("resume-export", pd, path)
    run("verify", pd, path)
    print("P43 child file limit 65536 partial unpublished resumed")


def exercise(root):
    atomic, path = root/"atomic", root/"singles"
    k = b"{demo}rank"
    rid = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        split(pd)
        assert c("BR.SET", X, BLOB) == "OK"
        assert c("BR.ZADD", k, 0, "a", 1, "b") == 2
        assert c("BR.PEXPIRE", k, 600000) == 1
        assert c("BR.HSET", "{demo}h", b"field", b"value") == 1
        assert c("BR.SADD", "{demo}s", b"member") == 1
        assert c("BR.RPUSH", "{demo}l", b"item") == 1
        version = c("BR.VERSION", k)[1]
        assert c("BR.APPLYV",1,k,version,"PEXPIRE",500000,"ID",rid)[0] == 1
        result = c("BR.RESULT", k, rid, "WITHSTATUS")
        assert result[0] == b"COMMITTED"
        limited(pd, root/"limited")
        run("export", pd, atomic)
        data = atomic.read_bytes()
        rows = decode(data, b"BFRST008")
        assert {key[0] for key in rows} == set(range(1,8))
        write(path, rows.items(), limit=1)
        run("verify", path)
        for kind in (3,4,5,6,7):
            victim = next(key for key in rows if key[0] == kind)
            bad = root/str(kind)
            write(bad, ((key, value if key != victim else value+b"!") for key,value in rows.items()), limit=1)
            run("verify", bad, reject="invalid")
        # An existing first key forces rejection. The 4 MiB of operands are
        # still bound to the conditional receipt and cannot fit a V10 part.
        big = token(3600000)+b"oversize"
        args = [x for i in range(4) for x in (X, BLOB)]
        assert c("BR.MSETNXID", big, *args) == 0
        run("export", pd, root/"single")
        run("export-shards", pd, root/"oversize", reject="exceeds")
        assert not (root/"oversize").exists()
        assert c("BR.RESULT", X, big, "WITHSTATUS") == [b"COMMITTED", 0]
        run("verify", pd, root/"single")
    with tikv() as pd:
        run("import", pd, path)
        run("verify", pd, path)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c("BR.GET", X) == BLOB and c("BR.HGET", "{demo}h", "field") == b"value"
            assert c("BR.SISMEMBER", "{demo}s", "member") == 1
            assert c("BR.LINDEX", "{demo}l", 0) == b"item"
            assert c("BR.ZRANGE", k, 0, -1, "WITHSCORES") == [b"a", b"0", b"b", b"1"]
            assert c("BR.RESULT", k, rid, "WITHSTATUS") == result
            assert 0 < c("BR.PTTL", k) < 500000
            assert c("BR.VERSION", k)[1] != result[1][1][0]
        print("P43 split", len(rows), rid.hex(), "five corruptions rejected oversized receipt preserved")


if __name__ == "__main__":
    if sys.argv[1:2] == ["limited"]:
        import os
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (65536,65536))
        os.execl(MODULE.parent/"bifrost-ctl", "bifrost-ctl", "export-shards", *sys.argv[2:])
    with TemporaryDirectory() as tmp:
        (gc if sys.argv[1:] == ["gc"] else exercise)(Path(tmp))
