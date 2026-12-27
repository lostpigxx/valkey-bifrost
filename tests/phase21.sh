#!/usr/bin/env bash
# Disposable local endpoints only. The fault build must never serve real traffic.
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
rustfmt --edition 2021 --check vendor/tikv-client/src/request/plan.rs vendor/tikv-client/src/request/plan_builder.rs vendor/tikv-client/src/transaction/transaction.rs
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib
python3 -m py_compile clients/python/bifrost_subscriptions.py tests/p21*.py
cargo build --locked --release
python3 tests/stack.py --split cargo test --locked --test locked -- --ignored
export BIFROST_MODULE="$target/release/libbifrost.$ext"
python3 tests/p21_gap.py
python3 tests/p21_stream.py
python3 tests/p21_publish.py
python3 tests/p21_independent.py
python3 tests/p21_aggregate.py
python3 tests/p21_integrity.py
python3 tests/p21_migration.py
python3 tests/p21_race.py
python3 tests/p21_crash.py
python3 tests/p21_demo.py
python3 tests/p21_model.py
cargo clippy --locked --features fault-injection --all-targets -- -D warnings
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$target/fault/libbifrost.$ext"
python3 tests/p21_faults.py
