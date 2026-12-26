#!/usr/bin/env bash
# Use only temporary databases, even when invoked from an existing demo shell.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD PYTHONOPTIMIZE
for tool in cargo python3 valkey-server valkey-cli pd-server tikv-server; do
    command -v "$tool"
done
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
set -x
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --release
python3 tests/module.py
python3 tests/stack.py cargo test --locked -- --ignored
python3 tests/stack.py --split cargo test --locked -- --ignored
python3 tests/stack.py python3 tests/module.py
python3 tests/stack.py python3 tests/cluster.py
python3 tests/consistency.py
python3 tests/regions.py
python3 tests/faults.py
python3 tests/recovery.py
python3 tests/receipts.py
python3 tests/sweep.py
python3 tests/strings.py
python3 tests/multi.py
python3 tests/restore.py
