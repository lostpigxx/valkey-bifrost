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
python3 -m py_compile clients/python/*.py tests/p42*.py
python3 tests/p42_model.py
python3 tests/p42_requests.py
python3 tests/p19_results.py
python3 tests/p27_retention.py
python3 tests/p42_control.py
