"""Independent append-only state and hash-chain oracle for both control stores."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import json

from module import Client as Raw, valkey
from diagnostics import diagnose
from p16_model import Session
from p19_ledger import Authority, probe, fails, InFlight
from p18_resolve import answer, lost, Unresolved
from bifrost_control import Ledger
from regions import split, assert_boundary
from stack import tikv

SEEDS = (19001,19002,19003,19004)
STEPS = 25000


def linked(index, previous, state):
    raw = json.dumps(state, sort_keys=True, separators=(",",":")).encode()
    return sha256(index.to_bytes(8,"big")+previous+raw).digest()


def expected(balance, epoch, busy, frozen):
    return dict(balance=balance,epoch=epoch,pending=busy,frozen=frozen)


def model(root, seed, peers):
    rng = Random(seed)
    with ExitStack() as opened:
        if peers:
            clients = [Session(root/f"{seed}-{i}",opened.enter_context(Raw(p))) for i,p in enumerate(peers)]
            stream = str(seed).encode()
            location = probe(clients[0],stream)
            def load(i):
                return Authority(clients[i],stream,location)
        else:
            def load(i):
                return Ledger(root/f"{seed}.db")
        logs = [load(0),load(1)]
        balance, epoch, busy, frozen = 0,1,None,False
        states = [expected(balance,epoch,busy,frozen)]
        tip = linked(0,bytes(32),states[0])
        logs[0].create(states[0])
        visited = set()
        for i in range(STEPS):
            choice = rng.randrange(100)
            j = rng.randrange(2)
            log, other = logs[j],logs[1-j]
            delta = rng.randrange(-200,201)

            def transition():
                with log.edit() as state:
                    assert state == states[-1]
                    if choice < 9:
                        state["balance"] += 1
                        raise InterruptedError()
                    if choice < 19:
                        return
                    if state["frozen"]:
                        state.update(frozen=False,pending=None,epoch=state["epoch"]+1)
                    elif choice < 30:
                        state["frozen"] = True
                    elif state["pending"] is None:
                        state["pending"] = delta
                    else:
                        if choice >= 50:
                            state["balance"] += state["pending"]
                        state["pending"] = None

            if choice < 9:
                fails(InterruptedError,transition)
                visited.add("abort")
            elif choice < 19:
                transition()
                visited.add("no-op")
            else:
                # On TiKV exercise two independently acquired views of the same
                # head and check an actual reply loss. SQLite serializes edits.
                if peers and choice%11 == 0:
                    with answer(log.client,lost):
                        ticket = fails(Unresolved,transition).ticket
                    assert other.result(ticket) == "committed"
                elif peers and choice%13 == 0:
                    def stale():
                        with other.edit() as stale_state:
                            transition()
                            stale_state["epoch"] += 99
                    fails(InFlight,stale)
                else:
                    transition()
                if frozen:
                    epoch += 1
                    busy, frozen = None,False
                    visited.add("advance")
                elif choice < 30:
                    frozen = True
                    visited.add("freeze")
                elif busy is None:
                    busy = delta
                    visited.add("prepare")
                else:
                    if choice >= 50:
                        balance += busy
                        visited.add("commit")
                    else:
                        visited.add("cancel")
                    busy = None
                states.append(expected(balance,epoch,busy,frozen))
                tip = linked(len(states)-1,tip,states[-1])
            assert other.snapshot() == (states[-1],tip.hex()), (seed,i)
            if (i+1)%5000==0:
                logs[j] = load(j)
                print("Log oracle",seed,i+1,"checked")
        assert len(visited)==7 and list(logs[1].history()) == states
        print("Log model",seed,STEPS,"steps",len(states),"states",tip.hex(),"passed")
        return len(states),tip


def run(peers):
    with TemporaryDirectory(prefix="p19-model-") as folder, ThreadPoolExecutor(len(SEEDS)) as pool:
        return list(pool.map(lambda seed: model(Path(folder),seed,peers),SEEDS))


if __name__ == "__main__":
    sqlite = run(None)
    with tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}") as a, valkey(f"pd_endpoints={pd}", "cache_entries=16") as b:
            with Raw(a) as observer, diagnose(observer,"P19","model"):
                assert run([a,b]) == sqlite
        assert_boundary(pd)
    print("P19 model total",2*STEPS*len(SEEDS),"steps passed")
