"""Independent membership oracle against live storage and the P24 wire codecs.

Exercise the producer head, immutable entries and event version binding. The
full SDK, lease and consumer protocols are covered by the other P24 suites.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from hashlib import sha256
import json
from random import Random

from module import Client as Raw, valkey
from p20_commands import apply, Stamp
from p24_versions import identity, Timeline, fails, Isolated
from bifrost_business import encode, decode, Event, Completion
from regions import split, assert_boundary
from stack import tikv

SEEDS = (24001,24002,24003,24004)
WIDTH, CHUNKS = 100,250


def oracle(producer, people, number, parent):
    # Do not use production serialization, roster validation or digest helpers.
    members = sorted(people.values(),key=lambda who:who[1])
    wire = json.dumps(["S21",producer,members], separators=(",",":")).encode("ascii")
    raw = b"V24"+(parent or bytes(40))+wire
    digest = sha256(raw).digest()
    return raw+digest, number.to_bytes(8,"big")+digest


def step_group(seed, batch, rng, peers, counts, transcript):
    domain = seed*1000+batch
    producer = identity(domain)
    stamp = replace(Stamp.fresh(), dataset=bytes.fromhex(producer[4]))
    prefix = b"{"+bytes.fromhex(producer[2])+b"}:"
    mark, head = prefix+b"dataset18",prefix+b"head24"
    w,r = peers
    (empty,mt),(current,ht) = w("BR.MGETV",mark,head)
    assert empty is current is None
    ok,(mt,) = w(*apply((mark,mt,"SET",stamp.encode())))
    assert ok==1
    history = Timeline(producer)
    active, versions, stale, committed = {}, [], [], []
    for i in range(WIDTH):
        if rng.randrange(2):
            w,r = r,w
        (seen,version),(progress,position) = r("BR.MGETV",head,mark)
        assert (seen,version,progress,position)==(current,ht,stamp.encode(),mt)
        x = rng.randrange(100)
        changing = False
        if not active or (x < 18 and len(active)<6):
            who = identity((seed*1000+batch)*100+i)
            active[who[1]]=who
            action,changing = "join",True
        elif x<32 and len(active)>1:
            del active[rng.choice(tuple(active))]
            action,changing = "remove",True
        elif x>=92:
            item,key,version_at_write = rng.choice(committed)
            raw = r("BR.GET", key)
            assert decode(item.operation_id,raw)==item
            if item.events:
                assert item.membership == versions[version_at_write-1][0]
                assert sorted(history.versions[version_at_write-1].members)==versions[version_at_write-1][1]
            else:
                assert history.versions[version_at_write-1].record==item
            counts["lookup"]+=1
            transcript.update(raw)
            continue
        else:
            action = "late" if x>=75 and stale else "publish"

        if changing:
            number = len(versions)+1
            row,following = oracle(producer,active,number,current)
            shuffled = list(active.values())
            rng.shuffle(shuffled)
            record = history.propose(shuffled)
            assert record.operation_id==b"\0p24:v:"+number.to_bytes(8,"big")
            assert record.result==row
            condition = (head,ht,"SET",following)
        else:
            op = bytes([i])+rng.randbytes(12)
            token,v = rng.choice(stale) if action=="late" else (current,ht)
            events = tuple(Event(b"paid",rng.randbytes(7)) for _ in range(1+rng.randrange(2)))
            record = Completion(op,op,b"ok",(),events,token)
            condition = (head,v,"CHECK")
        raw = encode(record)
        suffix = record.operation_id.hex().encode()
        opkey,done = prefix+b"op:"+suffix,prefix+b"done:"+suffix
        keys = [opkey,done]+[prefix+b"event:"+suffix+b":"+str(j).encode()
                             for j in range(len(record.events))]
        old = w("BR.MGETV",*keys)
        assert all(v is None for v,t in old)
        next_stamp = stamp.advance()
        values = [raw,record.result]+[b"pending"]*len(record.events)
        updates = [(k,t,"SET",new) for k,(_,t),new in zip(keys,old,values,strict=True)]
        cmd = apply(*updates,condition,(mark,mt,"SET",next_stamp.encode()))
        try:
            result = w(*cmd)
            receipt = r("BR.RESULT",opkey,cmd[-1],"WITHSTATUS")
            assert receipt==[b"COMMITTED",result] and isinstance(result,list), (receipt,result)
            if action=="late":
                assert result==[0,[]] and r("BR.MGETV",*keys)==old
                fails(Isolated,lambda:history.binding(record.membership))
            else:
                assert result[0]==1 and len(result[1])==len(keys)+2
                stamp,mt = next_stamp,result[1][-1]
                if changing:
                    if current:
                        stale.append((current,ht))
                    current,ht = following,result[1][-2]
                    versions.append((current,sorted(bytes.fromhex(name) for name in active)))
                committed.append((record,opkey,len(versions)))
            # Compare a second connection's single snapshot to the transition.
            snapshot = r("BR.MGET",head,mark,*keys)
            expected = [None]*len(keys) if action=="late" else values
            assert snapshot==[current,stamp.encode(),*expected]
            if action!="late":
                saved = decode(record.operation_id,snapshot[2])
                if changing:
                    actual = history.observe(saved)
                    assert actual.token==current and sorted(actual.members)==versions[-1][1]
                else:
                    assert history.binding(saved.membership)==len(versions)
            counts[action]+=1
            transcript.update(action.encode()+raw)
        except Exception:
            print("P24 failing model", seed,batch,i,action,"original ID",cmd[-1],flush=True)
            raise

    rebuilt = Timeline(producer)
    for item,key,number in committed:
        loaded = decode(item.operation_id,r("BR.GET",key))
        if item.events:
            assert rebuilt.binding(loaded.membership)==number
        else:
            assert rebuilt.observe(loaded).number==number
    assert rebuilt.head == current and len(rebuilt.versions)==len(versions)


def run(ports, chunks=CHUNKS):
    def model(seed):
        counts, transcript = Counter(), sha256()
        with Raw(ports[0]) as a, Raw(ports[1]) as b:
            rng = Random(seed)
            for batch in range(chunks):
                step_group(seed,batch,rng,(a,b),counts,transcript)
        assert sum(counts.values())==chunks*WIDTH and len(counts)==5
        return counts,transcript.hexdigest()
    with ThreadPoolExecutor(len(SEEDS)) as pool:
        results = list(pool.map(model,SEEDS))
    for seed, (counts,digest) in zip(SEEDS,results):
        print("P24 model",seed,sum(counts.values()),dict(counts),digest,flush=True)
    return results


def test(chunks=CHUNKS):
    with ExitStack() as stack:
        expected = run([stack.enter_context(valkey("backend=memory"))]*2,chunks)
    with tikv() as pd, ExitStack() as stack:
        split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", f"cache_entries={i}"))
                 for i in (0,64)]
        assert run(ports,chunks)==expected
        assert_boundary(pd)
    print("P24 membership model",2*chunks*WIDTH*len(SEEDS),"steps passed")


if __name__=="__main__":
    test()
