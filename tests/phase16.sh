#!/usr/bin/env bash
# Local-only business transaction acceptance. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/p16_lease.py
python3 tests/p16_versions.py
python3 tests/stack.py --split python3 tests/p16_cluster.py
python3 tests/p16_business.py
python3 tests/p16_idempotency.py
python3 tests/p16_outbox.py
python3 tests/p16_model.py
python3 tests/p16_history.py
cargo clippy --locked --all-targets --features fault-injection -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p16_sdk.py
python3 tests/p16_restore.py
python3 tests/p16_faults.py
