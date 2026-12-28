"""Reproduce the old writer race with the exact pre-P40 fault build."""
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch

import module
from gate import blocked
from module import Client, MODULE, ROOT, valkey
from p36_shards import run, X
from receipts import token
from stack import tikv

BASE = "ae995e9598ac602a848a86f32a92e15bd41a996c"
TARGET = ROOT/"target"/("p40-"+BASE[:10])
OLD = TARGET/"fault"/MODULE.name


def build(folder):
    from io import BytesIO
    from zipfile import ZipFile
    tree = subprocess.check_output(["git", "--no-lazy-fetch", "archive", "--format=zip", BASE,
                                    "build.rs", "Cargo.toml", "Cargo.lock", "src", "vendor",
                                    "clients/python", "tests"], cwd=ROOT)
    with ZipFile(BytesIO(tree)) as z:
        z.extractall(folder)
    cargo = Path(os.environ.get("CARGO_HOME", Path.home()/".cargo"))/"bin/cargo"
    subprocess.run([cargo if cargo.is_file() else "cargo", "build", "--locked", "--offline",
                    "--profile", "fault", "--features", "fault-injection", "--target-dir", TARGET],
                   cwd=folder, check=True)
    assert OLD.is_file() and (OLD.parent/"bifrost-ctl").is_file()


def race(path, legacy):
    rid = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as peer:
        assert peer("BR.INCRBY", X, 42, "ID", rid) == 42
        run("export-shards", pd, path)
    stale = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as peer:
        with blocked(pd, "locking", ("BR.INCRBY", X, 9, "ID", stale)) as (gate, _, sock):
            run("import", pd, path)
            assert peer("BR.GET", X) == b"42"
            gate.resume()
            reply = sock.read()
        assert peer("BR.RESULT", X, rid, "WITHSTATUS") == [b"COMMITTED", 42]
        if legacy:
            assert reply == 51 and peer("BR.GET", X) == b"51", reply
            assert peer("BR.RESULT", X, stale, "WITHSTATUS") == [b"COMMITTED", 51]
            print("P40 negative", BASE, "42 -> 51")
        else:
            assert reply.startswith("-ERR"), reply
            assert peer("BR.GET", X) == b"42"
            assert peer("BR.RESULT", X, stale, "WITHSTATUS") == [b"MISSING", None]
            run("verify", pd, path)
            print("P40 isolated", rid.hex(), stale.hex(), "42 MISSING")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        build(root/"legacy")
        with patch.object(module, "MODULE", OLD), patch("p36_shards.MODULE", OLD):
            race(root/"negative", True)
        race(root/"fixed", False)
