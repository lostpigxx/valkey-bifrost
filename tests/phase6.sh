#!/usr/bin/env bash
# Local-only Set acceptance. All Valkey, PD and TiKV processes are disposable.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export PYTHONUNBUFFERED=1
set -x
cargo build --locked --release
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
python3 tests/p6_set.py
python3 tests/p6_revision.py
python3 tests/p6_diff.py
python3 tests/p6_history.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p6_lifecycle.py
python3 tests/p6_restore.py
python3 tests/p6_faults.py
