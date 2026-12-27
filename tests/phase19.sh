#!/usr/bin/env bash
# Independent, throwaway PD deployments. Never accept a user database.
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
python3 -m py_compile clients/python/*.py tests/p19*.py
cargo build --locked --release
export BIFROST_MODULE="${CARGO_TARGET_DIR:-$PWD/target}/release/libbifrost.$ext"
python3 tests/p19_gap.py
python3 tests/p19_storage.py
python3 tests/p19_ledger.py
python3 tests/p19_workers.py
python3 tests/p19_results.py
python3 tests/p19_config.py
python3 tests/p19_fencing.py
python3 tests/p19_transfer.py
python3 tests/p19_history.py
python3 tests/p19_model.py
python3 tests/p19_restore.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="${CARGO_TARGET_DIR:-$PWD/target}/fault/libbifrost.$ext"
python3 tests/p19_faults.py
