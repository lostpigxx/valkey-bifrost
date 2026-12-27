#!/usr/bin/env bash
# Disposable local stores only. Fault injection must never serve real traffic.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export PYTHONUNBUFFERED=1
target="${CARGO_TARGET_DIR:-$PWD/target}"
set -x
python3 -m py_compile clients/python/*.py tests/diagnostics.py tests/p25*.py
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
cargo build --locked --release
export BIFROST_MODULE="$target/release/libbifrost.$ext"
python3 tests/p25_gap.py
python3 tests/p25_operations.py
python3 tests/p25_audit.py
python3 tests/p25_workers.py
python3 tests/p25_history.py
python3 tests/p25_bundle.py
python3 tests/p25_cli.py
python3 tests/p25_model.py
python3 tests/p25_campaign.py
python3 tests/p25_outage.py
cargo clippy --locked --features fault-injection --all-targets -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$target/fault/libbifrost.$ext"
python3 tests/p25_faults.py
