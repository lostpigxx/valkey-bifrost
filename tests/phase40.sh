#!/usr/bin/env bash
# Fault gates must be built separately. Never load this artifact into a real server.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
export PYTHONUNBUFFERED=1
set -x
cargo clippy --locked --profile fault --features fault-injection --all-targets -- -D warnings
cargo build --locked --profile fault --features fault-injection
python3 -m py_compile clients/python/*.py tests/p40*.py
python3 tests/p40_admission.py
python3 tests/p40_restore.py
python3 - <<'END'
import os, subprocess, tempfile
with tempfile.TemporaryDirectory() as gate:
    subprocess.run(["python3", "tests/stack.py", "--split", "cargo", "test", "--locked",
                    "--profile", "fault", "--features", "fault-injection", "--lib",
                    "restore_after_group_admission", "--", "--ignored"], check=True,
                   env=dict(os.environ, BIFROST_TEST_GATE="cross_admitted", BIFROST_TEST_DIR=gate))
    assert os.path.exists(os.path.join(gate,"resume"))
END
python3 tests/stack.py cargo test --locked --lib -- --ignored
python3 tests/stack.py --split cargo test --locked --lib -- --ignored
