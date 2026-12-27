"""Seeded lifecycle campaigns. Each block has independent initial state and a new shadow."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from p21_stream import routes, Raw, valkey, fails, Isolated, Unresolved, answer, lost, inspect, resolve
from p21_independent import publish, score, Adjust, Pending
from p22_cross import reopen, checkpoint, apply, plan
from p25_campaign import PRINT, FAULTS, order, LEASE
from p25_operations import begin, change, ProtectedQueue, Dynamic, operation, advance
from bifrost_audit import check
from bifrost_replay import plan as replay_plan, create, Replay
from bifrost_retention import retention
from bifrost_control import pack

SEEDS = (29001,29002,29003,29004)


def compact(c, base):
    c = reopen(c)
    c.freeze()
    pin = checkpoint(c,base)
    for keep in (2,None,1):
        apply(c,plan(c,keep=keep)["approval"],keep=keep)
    review = retention(c,base,pin)
    assert len(review["remove"])==1 and len(review["active"])==1
    assert retention(c,base,pin,approval=review["approval"])["removed"]==review["remove"]
    c.rotate(c.preview()["plan"])
    return c


def block(seed, n, streams, root, restart=None):
    p,a,b,shadow = streams
    rng = Random(seed*10000+n)
    s = Dynamic.enroll(p,[a])
    orders, evidence = [], []
    switches = list(FAULTS)
    rng.shuffle(switches)
    entry,leave = rng.choice(((1,2),(1,3),(2,3)))
    for i in range(4):
        if i==entry:
            code = begin(p,b,b"add","add")["approval"]
            with answer(b.sites[0].queue.client,lost):
                fails(Unresolved,lambda:advance(p,b,b"add",code))
            if restart:
                restart(0)
            assert inspect(b).outcome=="committed"
            resolve(b,inspect(b))
            assert s.status(b)=="joining"
            fails(Isolated,lambda:advance(p,b,b"add",code))
            assert advance(p,b,b"add",operation(p,b,b"add")["approval"])["effective_version"]==2
            s = Dynamic(p)
        if i==leave:
            assert change(p,b,b"remove","remove")["effective_version"]==3
            s = Dynamic(p)
        job = seed.to_bytes(4,"big")+n.to_bytes(4,"big")+bytes([i])+rng.randbytes(8)
        eid = publish(s,job)
        orders.append((eid,rng.randrange(1,100),rng.randrange(1,100)))
        assert s.version_of(eid) == 1+(i>=entry)+(i>=leave)
    pending = begin(p,b,b"exit","exit")
    fails(Pending,lambda:advance(p,b,b"exit",pending["approval"]))
    if restart:
        restart(1)
    s = Dynamic(p)
    sequence = list(range(4))
    rng.shuffle(sequence)
    left,right = 0,0
    for i in sequence:
        eid,delta,amount = orders[i]
        both = entry<=i<leave
        people = [a,b] if both else [a]
        assert s.roster(eid)==tuple(c.consumer for c in people)
        ticket = order(s,a,eid,delta,switches[i])
        left += delta
        if both:
            fails(Isolated,lambda:s.confirm(eid,[a],LEASE))
            fails(Pending,lambda:s.confirm(eid,people,LEASE))
            assert s.subscribe(b).deliver(eid,LEASE,changes=[Adjust(b"score",amount)])
            right += amount
        else:
            fails(Isolated,lambda:s.subscribe(b).claim(eid,LEASE))
        assert s.confirm(eid,people,LEASE)
        assert score(a)==str(left).encode() and (score(b) or b"0")==str(right).encode()
        evidence.append([s.queue.outbox._keys(eid)[1].hex(),switches[i],left,right])
        with PRINT:
            print("P29 order",seed,n,i,switches[i],eid.hex(),ticket.hex(),flush=True)
    assert advance(p,b,b"exit",operation(p,b,b"exit")["approval"])["status"]=="exited"
    if restart:
        restart(0)
    else:
        p = compact(p,root/"snapshot")
    first = operation(p,b,b"add")
    assert first["effective_version"]==2 and first["version"]==3 and first["status"]=="exited"
    s = Dynamic(p)
    inventory = check(p,[a,b])
    assert [r["version"] for r in inventory["history"]]==[
        1+(i>=entry)+(i>=leave) for i in range(4)]
    assert all(r["status"]=="delivered" for r in inventory["history"])
    before = [c.current() for c in (p,a,b)]
    selection = replay_plan(p,shadow,old=a)
    replay = create(p,shadow,selection["approval"],old=a)
    if restart:
        restart(1)
    total = 0
    for i in sequence:
        assert replay.status()["next"]==orders[i][0].hex()
        replay.step(LEASE)
        total += orders[i][1]
        assert score(shadow)==str(total).encode()
    assert Replay(p,shadow).status()["next"] is None and total==left
    for i,(eid,_,_) in enumerate(orders):
        assert s.confirm(eid,[a,b] if entry<=i<leave else [a],LEASE)
    assert before==[c.current() for c in (p,a,b)]
    return sha256(pack(evidence)).hexdigest()


def run(seed,groups=64, *, expected=None):
    chain = sha256()
    with TemporaryDirectory() as tmp, valkey("backend=memory") as port, Raw(port) as db:
        for n in range(groups):
            folder = Path(tmp)/str(n)
            folder.mkdir()
            flows = routes(folder,[],tag=f"soak{n}-".encode(),consumers=[b"credit",b"notify",b"copy"],
                           peers=[db],queue_type=ProtectedQueue)
            result = block(seed,n,flows,folder)
            chain.update(bytes.fromhex(result))
            if n==0:
                if expected is not None:
                    assert expected[seed]==result, (seed,expected[seed],result)
                with PRINT:
                    print("P29 in-memory",seed,result,flush=True)
    with PRINT:
        print("P29 completed",seed,4*groups,chain.hexdigest(),flush=True)
    return 4*groups


def soak(expected=None):
    from functools import partial
    with ThreadPoolExecutor(len(SEEDS)) as pool:
        count = sum(pool.map(partial(run,expected=expected),SEEDS))
    assert count==1024
    print("P29 1024 orders with repeated archive and independent rebuild passed")


if __name__=="__main__":
    soak()
