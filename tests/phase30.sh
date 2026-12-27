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
python3 -m py_compile clients/python/*.py tests/diagnostics.py tests/p30*.py
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
cargo build --locked --release
export BIFROST_MODULE="$target/release/libbifrost.$ext"
python3 tests/p30_preflight.py
python3 tests/p30_faults.py
python3 tests/p28_failover.py
python3 tests/p29_cli.py
