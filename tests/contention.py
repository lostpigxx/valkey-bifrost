"""Race two independent Valkey writers per build on a temporary split store."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path

import module
from cross import race
from regions import split
from stack import tikv


def compare(args):
    with ExitStack() as stack:
        pd = stack.enter_context(tikv(fixed_layout=True))
        builds = []
        for path in args.modules:
            module.MODULE = path.resolve(strict=True)
            ports = [stack.enter_context(module.valkey(f"pd_endpoints={pd}", "cache_entries=128"))
                     for _ in range(2)]
            with module.Client(ports[0]) as ctrl:
                assert ctrl("BR.SET", "warm", 0) == "OK"
            builds.append((path.stem, ports))
        separated = split(pd)
        for i in range(args.rounds):
            for name, ports in builds[::1 if i % 2 == 0 else -1]:
                result = race(ports, args.allow_baseline_errors and name == builds[0][0], args.hot)
                assert separated()
                print(json.dumps(dict(backend=name, run=i + 1, **result)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("modules", nargs=2, type=Path)
    parser.add_argument("--allow-baseline-errors", action="store_true")
    parser.add_argument("--hot", action="store_true", help="two writers, one shared key")
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    assert args.rounds > 0 and args.modules[0].stem != args.modules[1].stem
    compare(args)
