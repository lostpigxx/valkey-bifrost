"""Snapshot expiry and recovery after losing the importing process."""
from pathlib import Path
import select
import sys
from tempfile import TemporaryDirectory
import time

from gate import complete, control, crash
from module import Client, valkey
from receipts import token
from regions import split
from restore import ctl
from stack import tikv, wait

X, Y = "{demo}x", b"{demo}\0y"


def source(pd, file):
    separated = split(pd)
    rid = token(600000)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.MSET", X, 40, Y, b"\0\xff") == "OK"
        assert c("BR.PEXPIRE", X, 600000) == 1
        assert c("BR.INCRBY", X, 2, "ID", rid) == 42
        for i in range(20):
            assert c("BR.SET", f"{{demo}}{i}", i) == "OK"
        assert ctl(pd, 903, 1, 1, 2) == "slot=903 owner=2 epoch=2 revision=24"
    # A concurrent transaction after the first page must be absent from all pages.
    with control("export_page", "export", pd, file) as (gate, proc):
        with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as port, Client(port) as c:
            assert c("BR.MSET", X, 88, Y, 88) == "OK"
        gate.resume()
        assert complete(proc).startswith("exported records=")
    ctl("verify", pd, file, reject="differs")
    assert separated()
    return rid


def restore(pd, folder, file, rid, point):
    separated = split(pd)
    empty, fresh = folder/(point+"-empty"), folder/(point+"-restored")
    assert ctl("export", pd, empty) == "exported records=0"
    with control(point, "import", pd, file) as (gate, proc):
        if point == "lost_ack":
            gate.resume()
            out, err = proc.communicate(timeout=20)
            assert proc.returncode != 0 and "UNKNOWN" in err and not out, (out, err)
        else:
            crash(proc)
    if point == "prewritten":
        time.sleep(21)
        assert ctl("verify", pd, empty) == "verified target records=0"
        assert ctl(pd, 903) == "slot=903 owner=1 epoch=1 revision=0"
        # Only this known pre-commit crash is followed by a new import.
        assert ctl("import", pd, file).startswith("restored records=")
    assert ctl("verify", pd, file).startswith("verified target records=")
    ctl("export", pd, fresh)
    assert fresh.read_bytes() == file.read_bytes()
    assert ctl(pd, 903) == "slot=903 owner=2 epoch=2 revision=24"
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as old:
        assert old("BR.GET", X).startswith("-FENCED")
    with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as port, Client(port) as c:
        assert c("BR.MGET", X, Y) == [b"42", b"\0\xff"]
        assert 0 < c("BR.PTTL", X) < 600000
        assert c("BR.RESULT", X, rid) == c("BR.INCRBY", X, 2, "ID", rid) == 42
        assert c("BR.INCR", X) == 43
    assert ctl(pd, 903).endswith("revision=25") and separated()
    print(point, "import verified including binary data, receipt, TTL and fencing", flush=True)


def gc(folder):
    # Only the Rust integration test that spawned this process may advance GC.
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            for i in range(20):
                assert c("BR.SET", f"{{demo}}{i}", i) == "OK"
            assert c("BR.SET", X, 1, "PX", 350) == "OK"
            wait(lambda: c("BR.GET", X) is None)
        expired, ok = folder/"expired", folder/"ok"
        sweep = (pd, 903, "sweep", 1, 1)
        with control("sweep_page", *sweep) as a, control("export_page", "export", pd, expired) as b:
            print(pd, flush=True)
            assert select.select([sys.stdin], [], [], 40)[0] and input() == "advanced"
            for gate, proc in (a, b):
                gate.resume()
                out, err = proc.communicate(timeout=20)
                assert proc.returncode != 0 and "snapshot expired" in err, (out, err)
        assert not expired.exists()
        assert ctl(*sweep) == "slot=903 data_deleted=1 receipts_deleted=0"
        ctl("export", pd, ok)
        ctl("verify", pd, ok)
        assert separated()


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-dr-") as name:
        folder = Path(name)
        if sys.argv[1:] == ["gc"]:
            gc(folder)
        else:
            file = folder/"source"
            with tikv() as endpoint:
                rid = source(endpoint, file)
            for point in ("prewritten", "primary", "lost_ack"):
                with tikv() as endpoint:
                    restore(endpoint, folder, file, rid, point)
