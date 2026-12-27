#!/usr/bin/env bash
# Local, disposable services only. No user endpoint or external database.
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
python3 tests/stack.py --split cargo test --locked --test locked -- --ignored
python3 -m py_compile clients/python/*.py tests/p18*.py
cargo build --locked --release
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
python3 tests/p18_regions.py
python3 tests/p18_gap.py
python3 tests/p18_identity.py
python3 tests/p18_control.py
python3 tests/p18_authority.py
python3 tests/p18_marker.py
python3 tests/p18_guard.py
python3 tests/p18_evidence.py
python3 tests/p18_resolve.py
python3 tests/p18_admin.py
python3 tests/p18_demo.py
python3 tests/stack.py --split python3 tests/p18_cluster.py
python3 tests/p18_restore.py
python3 tests/p18_crash.py
python3 tests/p18_model.py
python3 tests/p18_history.py
cargo clippy --locked --all-targets --features fault-injection -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p18_faults.py
