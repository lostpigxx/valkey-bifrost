#!/usr/bin/env bash
# Run in this checkout only. Earlier suites require Cargo's default target path.
set -euo pipefail
cd "$(dirname "$0")/.."
unset BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR BIFROST_MODULE PYTHONOPTIMIZE
export PYTHONUNBUFFERED=1 CARGO_TARGET_DIR="$PWD/target"
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
export BIFROST_MODULE="$CARGO_TARGET_DIR/release/libbifrost.$ext"
# Storage-only suites. Historical suite numbers are retained for traceability.
suites=(3 4 5 6 7 8 9 10 11-14 16 20 33 36 37 38 40 42 43)
if (( $# == 0 )); then
    set -- "${suites[@]}"
fi
for suite in "$@"; do
    valid=false
    for name in "${suites[@]}"; do
        if [[ "$suite" == "$name" ]]; then
            valid=true
            break
        fi
    done
    if [[ "$valid" != true ]]; then
        echo "Expected one or more of ${suites[*]}" >&2
        exit 2
    fi
done
mkdir -p target
logs=$(mktemp -d target/regression.XXXXXXXX)
echo "Local logs $logs"
exec 3>&2
trap 'echo "Failed P$suite. See $log" >&3' ERR
for suite in "$@"; do
    log="$logs/p$suite.log"
    echo "Running P$suite"
    {
        case "$suite" in
            3) bash tests/correctness.sh
               python3 tests/leader.py ;;
            4) bash tests/phase4.sh --seed 460 --rounds 32 --steps 128 ;;
            11-14) bash tests/conditional.sh ;;
            *) bash "tests/phase$suite.sh" ;;
        esac
    } >"$log" 2>&1
    echo "Passed P$suite"
done
