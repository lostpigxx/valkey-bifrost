#!/usr/bin/env bash
# Run normal and fault-enabled modules in separate, disposable test clusters.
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
cargo build --locked --release
export BIFROST_MODULE="$PWD/target/release/libbifrost.$ext"
python3 tests/p5_hash.py
python3 tests/p5_diff.py
python3 tests/p5_history.py
python3 tests/p5_restore.py
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="$PWD/target/fault/libbifrost.$ext"
python3 tests/p5_sweep.py
python3 tests/p5_cache.py
python3 tests/p5_restore.py --lose-ack
python3 tests/p5_faults.py
