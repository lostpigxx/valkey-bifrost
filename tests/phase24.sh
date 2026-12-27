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
python3 -m py_compile clients/python/*.py tests/diagnostics.py tests/p24*.py
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
cargo build --locked --release
export BIFROST_MODULE="$target/release/libbifrost.$ext"
python3 tests/p24_gap.py
python3 tests/p24_versions.py
python3 tests/p24_publish.py
python3 tests/p24_add.py
python3 tests/p24_remove.py
python3 tests/p24_lifetime.py
python3 tests/p24_aggregate.py
python3 tests/p24_attempts.py
python3 tests/p24_bounds.py
python3 tests/p24_integrity.py
python3 tests/p24_cli.py
python3 tests/p24_restore.py
python3 tests/p24_workers.py
python3 tests/p24_history.py
python3 tests/p24_diagnostics.py
python3 tests/p24_crash.py
python3 tests/p24_model.py
cargo clippy --locked --features fault-injection --all-targets -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$target/fault/libbifrost.$ext"
python3 tests/p24_faults.py
