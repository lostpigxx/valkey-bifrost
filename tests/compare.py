"""Alternate two release builds on fresh stacks. No production endpoint is accepted."""
import argparse
import subprocess
from pathlib import Path

import matrix
import module
from stack import tikv

HOT = ("hot", "incr", 100, 2000)
SPREAD = ("spread", "incr", 100, 8000)
CASES = {
    "txn": [HOT, SPREAD],
    "fence": [("tag", "incr", 100, 2000), SPREAD],
    "group": [HOT, ("hot", "incr", 1, 1000), SPREAD],
    "read": [("hot", "100", 100, 40000), ("spread", "100", 100, 40000),
             ("spread", "90", 100, 24000), ("spread", "50", 100, 16000)],
}


def measure(path, cases, index, cache):
    module.MODULE = path.resolve(strict=True)
    with tikv() as pd, module.valkey(f"pd_endpoints={pd}", f"cache_entries={cache}") as port:
        with module.Client(port) as ctrl:
            assert ctrl("BR.SET", "warm", 0) == "OK"
            for n in range(1, 51):
                assert ctrl("BR.INCRBY", "warm", 1) == n
            for case in cases:
                matrix.trial(ctrl, port, case, path.stem, index, 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("suite", choices=CASES)
    parser.add_argument("modules", nargs=2, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cache", type=int, default=0)
    args = parser.parse_args()
    assert args.rounds > 0 and args.modules[0].stem != args.modules[1].stem
    matrix.LOAD.parent.mkdir(exist_ok=True, parents=True)
    subprocess.run(["rustc", "--edition=2021", "-O", Path(__file__).with_name("load.rs"),
                    "-o", matrix.LOAD], check=True)
    for i in range(args.rounds):
        for build in args.modules[::1 if i % 2 == 0 else -1]:
            measure(build, CASES[args.suite], i + 1, args.cache)
