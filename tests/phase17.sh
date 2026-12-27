#!/usr/bin/env bash
# Local-only cross-slot relay acceptance. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/stack.py --split cargo test --locked --test locked -- --ignored
cargo build --locked --release
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
python3 tests/p17_gap.py
python3 tests/p17_identity.py
python3 tests/p17_inbox.py
python3 tests/p17_relay.py
python3 tests/stack.py --split python3 tests/p17_cluster.py
python3 tests/p17_idempotency.py
python3 tests/p17_crash.py
python3 tests/p17_sqlite.py
python3 tests/p17_restore.py
python3 tests/p17_demo.py
python3 tests/p17_model.py
python3 tests/p17_history.py
cargo clippy --locked --all-targets --features fault-injection -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p17_faults.py
