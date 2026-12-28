#!/usr/bin/env bash
# Fault gates must be built separately. Never load this artifact into a real server.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
export PYTHONUNBUFFERED=1
set -x
cargo clippy --locked --profile fault --features fault-injection --all-targets -- -D warnings
cargo build --locked --profile fault --features fault-injection
python3 -m py_compile clients/python/*.py tests/p36*.py
python3 tests/p36_limits.py
python3 tests/p36_shards.py
python3 tests/p36_group.py
python3 tests/p31_bounds.py
python3 tests/p36_history.py
