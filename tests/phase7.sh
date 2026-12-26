#!/usr/bin/env bash
# Local-only ZSet acceptance. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/p7_zset.py
python3 tests/p7_revision.py
python3 tests/stack.py --split cargo test --locked --lib audit_missing_or_orphan_index_is_read_only -- --ignored
python3 tests/p7_diff.py
python3 tests/p7_history.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p7_lifecycle.py
python3 tests/p7_restore.py
python3 tests/p7_recovery.py
python3 tests/p7_faults.py
