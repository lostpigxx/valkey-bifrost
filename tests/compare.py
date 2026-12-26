"""Alternate two release builds on fresh stacks. No production endpoint is accepted."""
import argparse
from contextlib import ExitStack
import subprocess
from pathlib import Path

import matrix
import module
from stack import tikv

HOT = ("hot", "incr", 100, 2000)
SPREAD = ("spread", "incr", 100, 8000)
CASES = {
    "cross": [("spread", "incr", 100, 30000), ("spread", "0", 100, 20000),
              ("hot", "incr", 100, 30000), ("spread", "incr", 1, 1000)],
    "isolation": [("spread", "invalid", 100, 20000), ("spread", "incr", 100, 30000),
                  ("spread", "0", 100, 20000)],
    "tail": [("spread", "90", 100, 60000), ("spread", "50", 100, 32000),
             ("spread", "incr", 100, 30000), ("hot", "incr", 100, 20000)],
    "phase2": [("spread", "incr", 100, 30000), ("spread", "0", 100, 20000),
               ("spread", "incr", 32, 12000), ("hot", "incr", 100, 20000),
               ("spread", "incr", 1, 800)],
    "split": [("spread", "incr", 100, 15000)],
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


def paired(args, rounds):
    # Both modules must use compatible on-disk formats. Alternate within each
    # case on the same temporary database, never drive both at once.
    assert args.cache == 0, "paired trials require cache_entries=0"
    with ExitStack() as stack:
        pd = stack.enter_context(tikv(fixed_layout=args.split))
        builds = []
        for path in args.modules:
            module.MODULE = path.resolve(strict=True)
            port = stack.enter_context(module.valkey(f"pd_endpoints={pd}"))
            ctrl = stack.enter_context(module.Client(port))
            assert ctrl("BR.SET", "warm", 0) == "OK"
            for n in range(1, 51):
                assert ctrl("BR.INCRBY", "warm", 1) == n
            builds.append((path.stem, port, ctrl))
        if args.split:
            from regions import split
            separated = split(pd)
        for index in rounds:
            for case in CASES[args.suite]:
                for name, port, ctrl in builds[::1 if index % 2 == 0 else -1]:
                    matrix.trial(ctrl, port, case, name, index + 1, 1, split=args.split)
                    if args.split:
                        assert separated()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("suite", choices=CASES)
    parser.add_argument("modules", nargs=2, type=Path)
    parser.add_argument("--paired", action="store_true")
    parser.add_argument("--split", action="store_true",
                        help="force and verify a metadata/data Region boundary (implies --paired)")
    parser.add_argument("--fresh-pairs", action="store_true",
                        help="restart the temporary store between rounds (implies --paired)")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cache", type=int, default=0)
    args = parser.parse_args()
    args.split = args.split or args.suite in ("split", "phase2", "tail")
    assert args.rounds > 0 and args.modules[0].stem != args.modules[1].stem
    matrix.LOAD.parent.mkdir(exist_ok=True, parents=True)
    subprocess.run(["rustc", "--edition=2021", "-O", Path(__file__).with_name("load.rs"),
                    "-o", matrix.LOAD], check=True)
    if args.fresh_pairs:
        for index in range(args.rounds):
            paired(args, [index])
        raise SystemExit
    if args.paired or args.split:
        paired(args, range(args.rounds))
        raise SystemExit
    for i in range(args.rounds):
        for build in args.modules[::1 if i % 2 == 0 else -1]:
            measure(build, CASES[args.suite], i + 1, args.cache)
