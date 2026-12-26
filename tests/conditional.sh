#!/usr/bin/env bash
# Isolated local integration with deterministic fault gates.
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
python3 tests/p15_restart.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p11_snapshot.py
python3 tests/p12_lease.py
python3 tests/p13_apply.py
python3 tests/stack.py --split python3 tests/p13_cluster.py
python3 tests/p14_client.py
python3 tests/p15_queue.py
python3 tests/p15_model.py
python3 tests/p15_recovery.py
