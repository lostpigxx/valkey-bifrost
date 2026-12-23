import contextlib
import io
import json
import os
import sys
import urllib.request
from pathlib import Path
from contextlib import ExitStack
sys.path.insert(0, 'tests')
from stack import tikv, wait
import matrix
import module
matrix.LOAD = Path('target/perf/load')
lib = Path(f'target/release/libregion_probe.{module.EXT}').resolve(strict=True)


def run(pd, options, rounds, what, req=15000, clients=100, op='incr', check=lambda: True):
    with ExitStack() as stack:
        group = []
        for label, params in options.items():
            for key in ['LOCAL', 'TWO', 'CAP', 'N', 'PERM', 'REUSE']:
                os.environ['BFR_' + key] = str(params.get(key, 0))
            module.MODULE = lib if 'orig' not in label else Path(f'target/release/libbifrost.{module.EXT}').resolve()
            port = stack.enter_context(module.valkey(f'pd_endpoints={pd}'))
            ctrl = stack.enter_context(module.Client(port))
            assert ctrl('BR.SET', 'warm', 0) == 'OK'
            for i in range(50):
                assert ctrl('BR.INCRBY', 'warm', 1) == i + 1
            group.append((label, port, ctrl))
        for i in range(rounds):
            order = group[i % len(group):] + group[:i % len(group)] if len(group) > 2 else group[::1 if i % 2 == 0 else -1]
            for name, port, c in order:

                class Stats:

                    def __init__(self):
                        self.arr = []

                    def stats(self):
                        self.arr.append(c.stats())
                        return self.arr[-1]
                ctrl = Stats()
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    matrix.trial(ctrl, port, ('spread', op, clients, req), name, i + 1, 1)
                row = json.loads(out.getvalue())
                a, b = ctrl.arr
                z = {k[len('bifrost_z'):]: v - a[k] for k, v in b.items() if k.startswith('bifrost_z')}
                if z and op != 'invalid':
                    assert z['pc1'] + z['pc2'] == row['transactions'], (row, z)
                    assert row['cross_keys'] <= z['wn'] <= row['cross_keys'] + row['cross_splits'] * 48 and z['singn'] + row['cross_batches'] == row['transactions'], (row, z)
                print('PD ranges', [(r['start_key'], r['end_key']) for r in api(pd, 'regions')['regions']], file=sys.stderr, flush=True)
                assert check(), cuts(pd)
                row.update(phase=what, z=z)
                print(json.dumps(row), flush=True)


def api(pd, path, body=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(f'http://{pd}/pd/api/v1/{path}', data, headers={'Content-Type': 'application/json'})
    with opener.open(request, timeout=15) as reply:
        return json.load(reply)


def cuts(pd):
    return sorted((r['start_key'].upper() for r in api(pd, 'regions')['regions'] if '01' < r['start_key'].upper() < '0440'))


def split_half(pd, mode='cross'):
    boundary = '0120000000000000F9' if mode == 'local' else '0200000000000000F8'
    api(pd, 'config', {'max-replicas': 1})
    api(pd, 'regions/split', {'split_keys': [boundary]})

    def check():
        return cuts(pd) == [boundary]
    wait(check)
    return check

if __name__ == '__main__':
    mode = sys.argv[1]
    if mode not in ('diagnose', 'local', 'paired', 'wide', 'long', 'reuse', 'tune', 'tune2'):
        raise SystemExit('Unknown trial')
    with tikv() as pd:
        wait(lambda: api(pd, 'regions')['count'] >= 1)
        assert not cuts(pd)
        if mode == 'diagnose':
            run(pd, {'one': {}, 'two': {'TWO': 1}}, 3, 'same', check=lambda: not cuts(pd))
            ok = split_half(pd, mode)
            run(pd, {'split': {}, 'orig': {}}, 3, 'split', check=ok)
        elif mode == 'local':
            ok = split_half(pd, mode)
            run(pd, {'mixed': {'LOCAL': 1}, 'bucket': {'LOCAL': 2}}, 3, 'adjacent', check=ok)
        else:
            ok = split_half(pd, mode)
            if mode == 'paired':
                run(pd, {'single': {'LOCAL': 3}, 'force': {'LOCAL': 3, 'TWO': 1}, 'cross': {}}, 6, 'paired', check=ok)
            if mode == 'wide':
                run(pd, {'p8': {}, 'p4b32': {'N': 4, 'CAP': 32}, 'p6b32': {'N': 6, 'CAP': 32}, 'p4b32r': {'N': 4, 'CAP': 32, 'REUSE': 1}}, 4, 'wide', check=ok)
            if mode == 'long':
                run(pd, {'base': {}, 'reuse': {'REUSE': 1}}, 5, 'long', req=50000, check=ok)
            if mode == 'reuse':
                run(pd, {'p8': {}, 'reuse': {'REUSE': 1}, 'perm': {'PERM': 1}, 'both': {'PERM': 1, 'REUSE': 1}}, 4, 'reuse', check=ok)
            if mode == 'tune':
                run(pd, {f'p{n}': {'N': n} for n in [8, 4, 12, 6]}, 4, 'permits', check=ok)
            if mode == 'tune2':
                run(pd, {'p8': {}, 'p8b32': {'CAP': 32}, 'p6b32': {'CAP': 32, 'N': 6}, 'p8ttl': {'PERM': 1}}, 4, 'batch', check=ok)
