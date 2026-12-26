#!/usr/bin/env bash
# Local-only conditional write acceptance. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/p10_version.py
python3 tests/p10_cas.py
python3 tests/p10_receipts.py
python3 tests/p10_limits.py
python3 tests/stack.py --split python3 tests/p10_cluster.py
python3 tests/p10_model.py
python3 tests/p10_history.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p10_lifecycle.py
python3 tests/p10_restore.py
python3 tests/p10_faults.py
