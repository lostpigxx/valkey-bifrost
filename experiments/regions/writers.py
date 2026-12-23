import os
import sys
from pathlib import Path
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import json
import random
import collections
sys.path.insert(0, 'tests')
import module
import stack
import trials


def trial(ports):
    with module.Client(ports[0]) as a, module.Client(ports[1]) as b:
        keys = [f'shared:{i}' for i in range(128)]
        for key in keys:
            assert a('BR.SET', key, 0) == 'OK'
            assert b('BR.GET', key) == b'0'
        barrier = Barrier(48, timeout=10)

        def writes(worker):
            rng = random.Random(worker)
            with module.Client(ports[worker % 2]) as c:
                barrier.wait()
                results = []
                for _ in range(60):
                    key = rng.choice(keys)
                    results.append((key, c('BR.INCRBY', key, 1)))
                return results
        replies = {k: [] for k in keys}
        errors = collections.Counter()
        with ThreadPoolExecutor(48) as pool:
            for row in pool.map(writes, range(48)):
                for key, reply in row:
                    if isinstance(reply, int):
                        replies[key].append(reply)
                    else:
                        errors[reply] += 1
        mismatch = []
        for key, seq in replies.items():
            if sorted(seq) != list(range(1, len(seq) + 1)) or a('BR.GET', key) != str(len(seq)).encode() or b('BR.GET', key) != str(len(seq)).encode():
                mismatch.append(key)
        return dict(success=sum((len(seq) for seq in replies.values())), errors=errors, mismatch=mismatch)
with stack.tikv() as pd:
    stack.wait(lambda: trials.api(pd, 'regions')['count'] >= 1)
    check = trials.split_half(pd)
    for name in sys.argv[1:]:
        os.environ['BFR_REUSE'] = '1' if 'reuse' in name else '0'
        module.MODULE = Path(f'target/release/libbifrost.{module.EXT}').resolve(strict=True) if name == 'orig' else trials.lib
        with ExitStack() as stack2:
            ports = [stack2.enter_context(module.valkey('pd_endpoints=' + pd, 'cache_entries=128')) for _ in range(2)]
            for i in range(3):
                result = trial(ports)
                print(json.dumps(dict(name=name, run=i + 1, **result)), flush=True)
                assert check()
                assert not result['mismatch']
            if name != 'orig':
                with module.Client(ports[0]) as c:
                    print({k: v for k, v in c.stats().items() if 'split' in k or 'zskip' in k or 'deadlock' in k}, file=sys.stderr)
