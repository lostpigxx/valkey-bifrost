#!/usr/bin/env bash
# Local-only versioned receipt and split-region checks. All Valkey, PD and TiKV processes are disposable.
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
python3 tests/p18_regions.py
python3 tests/p16_versions.py
python3 tests/stack.py --split python3 tests/p16_cluster.py
