"""Reproducible end-to-end randomized faults. Every order has two independent consumers."""
from argparse import ArgumentParser
from collections import Counter
from random import Random

from p23_system import flows, system, Stream
from p21_independent import Pending, score
from p21_publish import publish, Adjust
from p18_guard import intercept
from p18_resolve import inspect, resolve, fails, answer, Isolated, Unresolved
from bifrost_evidence import Evidence
from stack import wait

FAULTS = ("prepare","ticket","lease","late","target","ack","frozen","sqlite",
          "control","data","aggregate","authority")
LEASE = 120000


def lose(endpoint, match):
    # Kill an actual module process after observing commit but before returning
    # the response to the SDK. A fresh process reconnects to the same PD.
    def fault(send,frame):
        reply = send(frame)
        if frame[0]==b"BR.APPLYV" and match(frame):
            assert reply[0]==1
            endpoint.restart()
            raise OSError("reply withheld")
        return reply
    return fault


def settle(control):
    diagnosis = inspect(control)
    assert diagnosis.outcome=="committed",diagnosis
    resolve(control,diagnosis)
    assert inspect(control).outcome=="clear"


def cutover(c):
    old = c.current()[0]["generation"]
    c.freeze()
    assert c.rotate(c.preview()["plan"]) == old+1


def order(peers, eid, fault, rng, prior):
    p,a,b = peers
    s = Stream(p)
    x,y = s.subscribe(a),s.subscribe(b)
    deltas = (rng.randrange(1,1000),rng.randrange(1,1000))
    ca,cb = [dict(changes=[Adjust(b"score",v)],result=b"\x00"+bytes([i])) for i,v in enumerate(deltas)]
    src, dst = a.sites[0].queue.client, a.sites[1].queue.client
    raw = src.peer
    assert raw("BR.DEL",a.sites[0].key).startswith("-PROTECTED ")
    assert raw("BR.SET",eid,b"delivered").startswith("-PROTECTED ")
    fails(Pending,lambda: s.confirm(eid,[a,b],LEASE))
    assert not s.queue.outbox.state(eid).delivered
    assert x.audit(eid)==y.audit(eid)=="unstarted"

    # First fault group: control admission, assignment or process recovery.
    if fault in ("prepare","ticket"):
        calls = []
        def delay(send,frame):
            if frame[0]==b"BR.APPLYV":
                calls.append(frame)
                if len(calls)==1+int(fault=="ticket"):
                    raise OSError("withheld until after fence")
            return send(frame)
        with answer(a.log.client,delay):
            ticket = fails(Unresolved,lambda: x.claim(eid,LEASE)).ticket
        assert a.log.result(ticket)=="pending"
        cutover(a)
        assert a.log.client.peer(*calls[-1])==[0,[]]
        assert a.log.result(ticket)=="conflict"
        fails(Isolated,lambda: x.audit(eid))
        x=s.subscribe(a)
    if fault=="authority":
        ctl = a.log.client
        with answer(ctl,lose(ctl.peer,lambda _:True)):
            ticket = fails(Unresolved,lambda: x.claim(eid,LEASE)).ticket
        assert a.log.result(ticket)=="committed"
        assert inspect(a).outcome=="pending"
        cutover(a)
        x=s.subscribe(a)
    if fault=="frozen":
        a.freeze()
        fails(Isolated,lambda: x.claim(eid,LEASE))
        assert y.deliver(eid,LEASE,**cb)
        fails(Isolated,lambda: s.confirm(eid,[a,b],LEASE))
        a.rotate(a.preview()["plan"])
        x=s.subscribe(a)
    if fault=="lease":
        with answer(src,lose(src.peer,lambda f:b":delivery:" in f[2] and f[4]==b"PX")):
            ticket = fails(Unresolved,lambda: x.claim(eid,LEASE)).ticket
        settle(a)
        h = x.recover(eid,ticket)
    else:
        h = x.claim(eid,3000 if fault=="late" else LEASE)
    assert h is not None

    # Independent subscriber B commits even when A has no usable relay.
    if fault=="late":
        delayed = intercept(a.sites[1],lambda:x.process(h,**ca))
        assert inspect(a).outcome=="pending"
        cutover(a)
        assert dst.peer(*delayed)==[0,[]]
        x=s.subscribe(a)
        assert x.audit(eid)=="pending" and x.lookup(eid) is None
        assert (int(score(a) or 0),int(score(b) or 0))==prior
    if fault in ("target","ack"):
        client = dst if fault=="target" else src
        def hit(f):
            return fault=="target" or (b":relay:" in f[2] and f[5][:1]==b"D")
        with answer(client,lose(client.peer,hit)):
            fails(Unresolved,lambda: x.process(h,**ca))
        assert inspect(a).outcome=="committed"
    if fault=="sqlite":
        local = y._flow.inbox
        def halt(*_):
            raise InterruptedError()
        local.finish = halt
        grant = y.claim(eid,LEASE)
        fails(InterruptedError,lambda: y.process(grant,**cb))
        assert int(score(b))==prior[1]+deltas[1]
        settle(b)
        y=s.subscribe(b)
        assert y.resume(grant)
    elif fault!="frozen":
        assert y.deliver(eid,LEASE,**cb)
    assert y.audit(eid)=="delivered"
    assert not s.queue.outbox.state(eid).delivered
    if fault in ("target","ack"):
        fails(Isolated,lambda: s.confirm(eid,[a,b],LEASE))
        settle(a)
        if fault=="target":
            assert x.audit(eid)=="confirmable" and x.resume(h)
    elif fault=="late":
        wait(lambda: x._flow.box.state(h.grant.event_id).owner is None)
        current = x.claim(eid,LEASE)
        assert x.retire(current,x.attempt(eid).nonce) is None
        assert x.audit(eid)=="retired"
        assert x.process(current,**ca)
    else:
        if fault=="data":
            dst.peer.restart()
        if fault=="control":
            a.log.client.peer.restart()
        assert x.process(h,**ca)
    assert x.audit(eid)=="delivered"
    assert not y.deliver(eid,LEASE,**cb) and not x.deliver(eid,LEASE,**ca)
    assert s.report(eid,[b,a])=={a.consumer:"delivered", b.consumer:"delivered"}
    if fault=="aggregate":
        client = p.sites[0].queue.client
        with answer(client,lose(client.peer,lambda f: b":relay:" in f[2] and f[5][:1]==b"D")):
            fails(Unresolved,lambda: s.confirm(eid,[a,b],LEASE))
        settle(p)
    else:
        assert s.confirm(eid,[a,b],LEASE)
    assert s.confirm(eid,[b,a],LEASE) and s.audit(eid,[a,b])=="delivered"
    current = tuple(u+v for u,v in zip(prior,deltas))
    assert (int(score(a)),int(score(b)))==current
    return current


def campaign(env,seed,cycles):
    rng = Random(seed)
    counts = Counter()
    expected, observed = [0,0],[0,0]
    for cycle in range(cycles):
        faults = list(FAULTS)
        rng.shuffle(faults)
        for j, fault in enumerate(faults):
            if j%3==0:
                tag = f"{seed}/{cycle}/{j}".encode()
                peers = flows(*env,tag,create=True)
                prior = (0,0)
                events = set()
            p,a,b = peers
            job = rng.randbytes(24)
            eid = publish(Stream(p),job)
            print("Campaign",seed,cycle,j,fault,job.hex(),flush=True)
            current = order(peers,eid,fault,rng,prior)
            counts[fault]+=1
            events.add(eid)
            for i in range(2):
                expected[i]+=current[i]-prior[i]
            prior = current
            if j%3==2:
                # Use different frontends and re-read the complete histories.
                peers = flows(*env,tag,reverse=True)
                for flow in peers:
                    ledger = Evidence(flow)
                    assert set(ledger.require_consistent().values())=={"delivered"}
                    assert len(ledger.confirmed)==3
                    assert inspect(flow).outcome=="clear"
                assert Evidence(peers[0]).confirmed==events
                assert not list(Stream(peers[0]).pending())
                for i,c in enumerate(peers[1:]):
                    observed[i]+=int(score(c))
    assert counts==Counter({name:cycles for name in FAULTS}) and observed==expected
    print("Campaign passed",seed,cycles*len(FAULTS),"orders",expected)


if __name__=="__main__":
    parser=ArgumentParser()
    parser.add_argument("--seeds",type=int,nargs="+",default=[23001,23002,23003,23004])
    parser.add_argument("--cycles",type=int,default=2)
    args=parser.parse_args()
    assert args.cycles>0 and len(set(args.seeds))==len(args.seeds)
    with system() as env:
        for seed in args.seeds:
            campaign(env,seed,args.cycles)
        counts = [sum(e.kills for e in group) for group in env[1:3]]
        assert counts==[5*args.cycles*len(args.seeds),2*args.cycles*len(args.seeds)],counts
        print("P23 server kills, business and authority",counts)
