#!/usr/bin/env bash
# Local-only List acceptance. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/p8_list.py
python3 tests/p8_revision.py
python3 tests/stack.py --split cargo test --locked --lib audit_list_gap_is_read_only -- --ignored
python3 tests/p8_diff.py
python3 tests/p8_history.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p8_lifecycle.py
python3 tests/p8_restore.py
python3 tests/p8_faults.py
