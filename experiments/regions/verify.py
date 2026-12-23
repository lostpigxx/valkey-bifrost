import os
import sys
from pathlib import Path
sys.path.insert(0, 'tests')
import module
import stack
import trials
import cross
module.MODULE = trials.lib
os.environ['BFR_REUSE'] = '1'
with stack.tikv() as pd:
    stack.wait(lambda: trials.api(pd, 'regions')['count'] >= 1)
    check = trials.split_half(pd)
    cross.writers(pd)
    with module.valkey('pd_endpoints=' + pd, 'cache_entries=128') as port, module.Client(port) as c:
        cross.mixed(port)
        cross.discarded(port, c)
        print('reused', c.stats()['bifrost_zskipped'], 'first', c.stats()['bifrost_zfirst'], 'relock', c.stats()['bifrost_zrelock'], '2pc', c.stats()['bifrost_zpc2'])
    assert check()
    print('mixed, discarded and concurrent writers OK')
