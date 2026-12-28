"""Build the exact pre-P35 server, tool and SDK without changing the checkout."""
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

import module
from module import ROOT, MODULE
from p33_partition import frontend, ExitStack
from p35_rollback import routes, MEMBERS, ProtectedQueue, attach, key
from bifrost_dr import paths

BASE = "9ee2e56ecc3e8579f73b8bbe8078e7cc03276b49"
TARGET = ROOT/"target"/("p39-"+BASE[:10])
OLD = TARGET/"release"/MODULE.name


def build(folder):
    source = subprocess.check_output(["git", "--no-lazy-fetch", "archive", "--format=zip", BASE,
                                      "build.rs", "Cargo.toml", "Cargo.lock", "src", "vendor",
                                      "clients/python", "tests"], cwd=ROOT)
    with ZipFile(BytesIO(source)) as z:
        z.extractall(folder)
    cargo = Path(os.environ.get("CARGO_HOME", Path.home()/".cargo"))/"bin/cargo"
    subprocess.run([cargo if cargo.is_file() else shutil.which("cargo"), "build", "--offline",
                    "--release", "--locked", "--target-dir", TARGET], cwd=folder, check=True)
    assert OLD.is_file() and (OLD.parent/"bifrost-ctl").is_file()
    print("P39 legacy", BASE)


def upgrade(root, pd, control, stack):
    legacy = root/"legacy"
    build(legacy)
    with patch.object(module, "MODULE", OLD), ExitStack() as prior:
        db, log = frontend(prior, pd), frontend(prior, control)
        subprocess.run([sys.executable, ROOT/"tests/p39_legacy.py", legacy, pd,
                        str(db.conn.getpeername()[1]), str(log.conn.getpeername()[1])],
                       check=True, env=dict(os.environ, BIFROST_MODULE=str(OLD)))
    spec, path, files = paths(root/"early.json")
    db, log = frontend(stack, pd), frontend(stack, control)
    folder = root/"live"
    local = routes(folder, [], consumers=MEMBERS, provision=False, peers=[db],
                   queue_type=ProtectedQueue)
    group = [attach(folder, log, c, spec["authority"]) for c in local]
    assert [key(c) for c in group] == list(files["controls"])
    assert [c.current()[1] for c in group] == spec["tips"]
    assert files["business"].read_bytes()[:8] == b"BFRST009"
    return db, log, group, (path, spec["pin"], files)


def downgrade(root, image):
    from p25_cli import cli
    path, pin, files = image
    spec = root/"new.json"
    spec.write_text(json.dumps(dict(manifest=path, **files), default=str))
    result = subprocess.run([OLD.parent/"bifrost-ctl", "verify", files["business"]],
                            capture_output=True, text=True, timeout=60)
    assert result.returncode == 1 and "invalid" in result.stderr, result
    sdk = root/"legacy/clients/python/bifrost_dr.py"
    assert cli(sdk, spec, "verify", pin, ok=False)["error"] == "Isolated"
    print("P39 downgrade rejected V10 B36")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        build(Path(tmp))
