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
suites=(3 4 5 6 7 8 9 10 11-15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44)
if (( $# == 0 )); then
    set -- "${suites[@]}"
fi
for suite in "$@"; do
    case "$suite" in
        [3-9]|10|11-15|1[6-9]|2[0-9]|3[0-9]|4[0-4]) ;;
        *) echo "Expected one or more of ${suites[*]}" >&2; exit 2 ;;
    esac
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
            11-15) bash tests/conditional.sh ;;
            *) bash "tests/phase$suite.sh" ;;
        esac
    } >"$log" 2>&1
    echo "Passed P$suite"
done

if [[ -f "$logs/p25.log" && -f "$logs/p29.log" ]]; then
    trap - ERR
    python3 tests/p29_verify.py "$logs/p25.log" "$logs/p29.log"
fi

if [[ -f "$logs/p30.log" && -f "$logs/p31.log" && -f "$logs/p32.log" &&
      -f "$logs/p33.log" && -f "$logs/p34.log" ]]; then
    trap - ERR
    python3 tests/p34_verify.py "$logs"/p{30,31,32,33,34}.log
fi

if [[ -f "$logs/p35.log" && -f "$logs/p36.log" && -f "$logs/p37.log" &&
      -f "$logs/p38.log" && -f "$logs/p39.log" ]]; then
    trap - ERR
    python3 tests/p39_verify.py "$logs"/p{35,36,37,38,39}.log
fi

if [[ -f "$logs/p40.log" && -f "$logs/p41.log" && -f "$logs/p42.log" &&
      -f "$logs/p43.log" && -f "$logs/p44.log" ]]; then
    trap - ERR
    python3 tests/p44_verify.py "$logs"/p{40,41,42,43,44}.log
fi
