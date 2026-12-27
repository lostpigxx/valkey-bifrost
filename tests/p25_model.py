"""Independent wire oracle vs real management decoder and replay, finite histories."""
from collections import Counter
from dataclasses import replace
from hashlib import sha256
from random import Random
import json

from p24_versions import identity, Timeline, fails, Isolated
from p24_model import oracle
from bifrost_business import Completion, encode, decode
from bifrost_managed import observe


def wire(value):
    return json.dumps(value, separators=(",",":")).encode("ascii")


def record(op, data):
    return Completion(op,op,data,(),())


def fresh(p):
    chain = Timeline(p)
    chain.plans,chain.decisions = {},{}
    return chain


def run(seed, groups=1000):
    rng = Random(seed)
    counts = Counter()
    for group in range(groups):
        producer = identity(0)
        active = {1:identity(1),2:identity(2)}
        gone,exited,plans,success,orders = {},set(),{},{},[]
        number = 1
        body,head = oracle(producer,active,1,None)
        chain = fresh(producer)
        history = []
        def append(rec):
            raw = encode(rec)
            observe(chain,decode(rec.operation_id,raw))
            history.append((rec.operation_id,raw))
        append(record(b"\0p24:v:"+number.to_bytes(8,"big"),body))
        for i in range(100):
            pick = rng.randrange(100)
            if not plans or pick < 30:
                oid = rng.randbytes(9)
                options = ["add"]
                if len(active)>1:
                    options.append("remove")
                if gone.keys()-exited:
                    options.append("exit")
                verb = rng.choice(options)
                if verb=="add":
                    who = 3+i
                elif verb=="remove":
                    who = rng.choice(sorted(active))
                else:
                    who = rng.choice(sorted(gone.keys()-exited))
                body = wire(["P25",producer,identity(who),verb,head.hex(),[1,1]])
                append(record(b"\0p24:plan25:"+oid,body))
                plans[oid] = (head,verb,who,body)
                label = "register"
            elif pick<68:
                oid = list(plans)[-1] if rng.randrange(2) else rng.choice(list(plans))
                parent,verb,who,plan = plans[oid]
                after = dict(active)
                if verb=="exit":
                    op = b"\0p24:exit:"+bytes.fromhex(identity(who)[4])
                    token = head
                    body = wire(["X24",gone[who].hex(),identity(who)])
                else:
                    if verb=="add":
                        after[who]=identity(who)
                    else:
                        after.pop(who,None)
                    body,token = oracle(producer,after,number+1,head)
                    op = b"\0p24:v:"+(number+1).to_bytes(8,"big")
                rec = record(op,b"M25"+bytes([len(oid)])+oid+sha256(plan).digest()+body)
                if parent!=head or oid in success or who in exited:
                    fails(Isolated,lambda:observe(chain,rec))
                    label = "stale"
                elif pick%7==0:
                    bad = replace(rec,result=rec.result[:-1]+bytes([rec.result[-1]^1]))
                    fails(Isolated,lambda:observe(chain,bad))
                    label = "corrupt"
                else:
                    append(rec)
                    if verb=="exit":
                        exited.add(who)
                    else:
                        number += 1
                        if verb=="remove":
                            gone[who] = token
                    active,head = after,token
                    success[oid] = token.hex()
                    label = verb
            elif pick<85 or not orders:
                assert chain.binding(head)==number
                orders.append((number,head,sorted(active)))
                label = "publish"
            elif pick<98:
                n,token,people = rng.choice(orders)
                version = chain.versions[n-1]
                assert version.token==token and set(version.members)=={k.to_bytes(5,"big") for k in people}
                label = "historical"
            else:
                chain = fresh(producer)
                for op,raw in history:
                    observe(chain,decode(op,raw))
                label = "reopen"
            counts[label]+=1
            assert chain.head==head and len(chain.versions)==number
            assert chain.decisions==success and chain.plans.keys()==plans.keys()
            assert set(chain.versions[-1].members)=={k.to_bytes(5,"big") for k in active}
            assert chain.exited=={identity(k)[4] for k in exited}
    assert sum(counts.values())==100*groups and len(counts)==9
    print("P25 model",seed,100*groups,dict(counts),flush=True)


if __name__ == "__main__":
    for seed in range(25001,25005):
        run(seed)
    print("P25 management model 400000 steps passed")
