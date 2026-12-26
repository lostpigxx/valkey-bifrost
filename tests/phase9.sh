#!/usr/bin/env bash
# Local-only whole-key acceptance. All Valkey, PD and TiKV processes are disposable.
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
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
cargo build --locked --release
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
python3 tests/p9_keys.py
python3 tests/p9_scan.py
python3 tests/p9_receipts.py
python3 tests/p9_limits.py
python3 tests/stack.py --split python3 tests/p9_cluster.py
python3 tests/p9_diff.py
python3 tests/p9_history.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p9_lifecycle.py
python3 tests/p9_restore.py
python3 tests/p9_faults.py
