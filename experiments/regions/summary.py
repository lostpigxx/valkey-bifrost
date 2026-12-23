from pathlib import Path
from statistics import median
import json
import csv
import sys
import collections
base = Path(sys.argv[1])


def convert(r):
    c = r['cross_batches']
    z = r['z']
    n = r['transactions']
    m = r['write']['n']
    out = dict(test=r['phase'], name=r['backend'], run=r['run'], clients=r['clients'], n=m, ops=r['ops_s'], avg=r['write']['avg_us'], p99=r['write']['p99_us'], cmds=round(m / n, 2), tx=n, cross=c, avgsize=round(r['cross_keys'] / max(c, 1), 2), splits=r['cross_splits'], crosskeys=r['cross_keys'])
    if not z:
        return out
    v = out.update
    v(pc1=z['pc1'], pc2=z['pc2'], one_pct=round(100 * z['pc1'] / n, 2), shards=round(z['shards'] / n, 3), first=z['first'], relock=z['relock'], skip=z['skipped'], ttlcount=z['ttlcount'])
    for k in 'start lock ttl prep finish batchtime'.split():
        out[k] = round(z[k] / max(1, c) / 1000, 1)
    for k in 'pre prim cts fut'.split():
        out[k] = round(z[k] / n / 1000, 1)
    for k, den in [('sec', 'secn'), ('single', 'singn'), ('wait', 'wn'), ('weights', 'wn'), ('lane', 'ln')]:
        out[k] = round(z[k] / max(1, z[den]) / 1000, 1)
    return out


def summary(paths, cols=None):
    g = collections.defaultdict(list)
    for f in paths:
        for line in (base / (f + '.jsonl')).read_text().splitlines():
            r = json.loads(line)
            g[f, r['backend']].append(convert(r))
    if not g:
        return
    keys = list(list(g.values())[0][0])
    with open(base / 'summary.csv', 'w', newline='') as t:
        w = csv.DictWriter(t, keys, lineterminator='\n')
        w.writeheader()
        for k, rs in g.items():
            w.writerows(rs)
    if not cols:
        cols = 'ops avg p99 cmds avgsize splits one_pct start lock ttl prep finish batchtime wait weights lane pre prim cts sec'.split()
    print('group', ' '.join(cols))
    for k, rs in g.items():
        md = lambda key: round(median((r.get(key, 0) for r in rs)), 2)
        print(*k, *[md(key) for key in cols], [int(r['ops']) for r in rs])

if __name__ == '__main__':
    summary('paired diagnose reuse local tune tune2 wide long'.split())
