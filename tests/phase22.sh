#!/usr/bin/env bash
# Disposable local services and local control files only.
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
python3 -m py_compile clients/python/*.py tests/p22*.py
cargo build --locked --release
export BIFROST_MODULE="${CARGO_TARGET_DIR:-$PWD/target}/release/libbifrost.$ext"
python3 tests/p22_gap.py
python3 tests/p22_segments.py
python3 tests/p22_archive.py
python3 tests/p22_damage.py
python3 tests/p22_cli.py
python3 tests/p22_crash.py
python3 tests/p22_model.py
python3 tests/p22_cross.py
