#!/usr/bin/env bash
# Long local campaigns. Fault builds are only for disposable test databases.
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
python3 -m py_compile clients/python/*.py tests/p23*.py
cargo build --locked --release
export BIFROST_MODULE="${CARGO_TARGET_DIR:-$PWD/target}/release/libbifrost.$ext"
python3 tests/p23_upgrade.py
python3 tests/p23_outage.py
python3 tests/p23_campaign.py --seeds 23001 23002 23003 23004 --cycles 2
cargo build --locked --profile fault --features fault-injection
export BIFROST_MODULE="${CARGO_TARGET_DIR:-$PWD/target}/fault/libbifrost.$ext"
python3 tests/p4_random.py --seed 2319 --rounds 128 --steps 512
