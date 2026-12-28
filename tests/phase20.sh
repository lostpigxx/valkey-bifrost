#!/usr/bin/env bash
# Reproducible local verification. All services and files are disposable.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_DIR BIFROST_TEST_GATE PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export PYTHONUNBUFFERED=1
target="${CARGO_TARGET_DIR:-$PWD/target}"
set -x
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
cargo build --locked --release
export BIFROST_MODULE="$target/release/libbifrost.$ext"
python3 tests/p20_commands.py
python3 tests/p20_restore.py
