"""Every order loses a response, verifies the original ticket and checks its balance."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from random import Random
from threading import Lock
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p21_stream import routes, inspect, resolve, lost, answer, fails, Unresolved
from p21_independent import publish, score, Adjust, Pending
from p25_operations import Dynamic, change, ProtectedQueue
from bifrost_audit import check

PRINT = Lock()
FAULTS = ("project","claim","target","ack")
LEASE = 600000


def settle(control, ticket):
    report = inspect(control)
    assert report.outcome == "committed"
    resolve(control, report)
    assert control.sites[report.index].queue.client.resolve(ticket.id).applied


def order(s, a, eid, amount, point):
    x = s.subscribe(a)
    src, dst = [site.queue.client for site in a.sites]
    def fail(send, cmd):
        if cmd[0] == b"BR.APPLYV" and (point=="project" or
                point=="claim" and cmd[4]==b"PX" or
                point=="ack" and b":relay:" in cmd[2] and cmd[5][:1]==b"D"):
            return lost(send,cmd)
        return send(cmd)
    if point in ("project","claim"):
        with answer(src, fail):
            ticket=fails(Unresolved,lambda:x.claim(eid,LEASE)).ticket
        settle(a,ticket)
        h=x.recover(eid,ticket) if point=="claim" else x.claim(eid,LEASE)
    else:
        h=x.claim(eid,LEASE)
    options = dict(changes=[Adjust(b"score",amount)],result=eid[:8])
    if point in ("target","ack"):
        with answer(dst,lost) if point=="target" else answer(src,fail):
            ticket=fails(Unresolved,lambda:x.process(h,**options)).ticket
        settle(a,ticket)
        if point=="target":
            assert x.audit(eid)=="confirmable" and x.resume(h)
    else:
        assert x.process(h,**options)
    assert x.audit(eid)=="delivered" and not x.deliver(eid,LEASE,**options)
    return ticket.id


def campaign(seed,groups):
    counts = Counter()
    rng = Random(seed)
    with TemporaryDirectory() as tmp, valkey("backend=memory") as port, Raw(port) as db:
        for group in range(groups):
            tag = f"{seed}-{group}-".encode()
            p,a,b = routes(Path(tmp),[],tag=tag,peers=[db],queue_type=ProtectedQueue)
            s = Dynamic.enroll(p,[a])
            cases = list(FAULTS)
            rng.shuffle(cases)
            events = []
            for i in range(4):
                if i in (1,3):
                    verb = "add" if i==1 else "remove"
                    assert change(p,b,verb.encode(),verb)["effective_version"]==1+(1 if i==1 else 2)
                    s = Dynamic(p)
                job = tag+rng.randbytes(12)
                events.append(publish(s,job))
            sequence = list(range(4))
            rng.shuffle(sequence)
            left = right = 0
            for i in sequence:
                eid = events[i]
                peers = [a,b] if i in (1,2) else [a]
                assert s.roster(eid)==tuple(c.consumer for c in peers)
                fails(Pending,lambda:s.confirm(eid,peers,LEASE))
                delta = rng.randint(1,999)
                ticket = order(s,a,eid,delta,cases[i])
                left += delta
                if b in peers:
                    delta = rng.randint(1,999)
                    assert s.subscribe(b).deliver(eid,LEASE,changes=[Adjust(b"score",delta)])
                    right += delta
                assert score(a)==str(left).encode() and (score(b) or b"0")==str(right).encode()
                assert s.confirm(eid,peers,LEASE) and s.confirm(eid,peers,LEASE)
                counts[cases[i]] += 1
                with PRINT:
                    print("P25 order",seed,group,i,cases[i],eid.hex(),ticket.hex(),flush=True)
            change(p,b,b"exit","exit")
            result = check(p,[a,b])
            assert len(result["history"])==4 and all(row["status"]=="delivered" for row in result["history"])
    assert counts == dict.fromkeys(FAULTS,groups)
    return 4*groups


def run(groups=50):
    with ThreadPoolExecutor(5) as pool:
        totals = list(pool.map(lambda seed:campaign(seed,groups), range(25101,25106)))
    print("P25 randomized orders",sum(totals),"passed")


if __name__=="__main__":
    run()
