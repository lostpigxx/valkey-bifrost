"""32 in-flight management calls across two overlapping real TiKV outages."""
from contextlib import ExitStack
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from p23_outage import (Endpoint, crash, probe, Session, restartable_tikv, wait,
                        split, assert_boundary, ServerError)
from p25_faults import ACTIONS, STEPS, OID, target, scenario
from p25_operations import Dynamic, operation, answer, fails, inspect, resolve, Unresolved


def hold(root, db, log, loc, action, step, sent):
    tag = f"{action}-{step}-{sent}".encode()
    p,b,call = scenario(root,db,log,loc,tag,action)
    client, count = target(p,step)
    frames = []
    def intercept(send,frame):
        nonlocal count
        if frame[0]==b"BR.APPLYV":
            count -= 1
            if not count:
                frames.append(frame)
                if sent:
                    assert send(frame)[0] == 1
                raise OSError("detached")
        return send(frame)
    with answer(client,intercept):
        ticket = fails(Unresolved,call).ticket
    cmd, = frames
    assert cmd[-1] == ticket.id
    def verify():
        applied = (step=="data" and sent) or step=="settle"
        if step!="data":
            assert p.log.result(ticket) == ("committed" if sent else "pending")
        else:
            assert db("BR.RESULT",ticket.key,ticket.id,"WITHSTATUS")[0] == (
                b"COMMITTED" if sent else b"MISSING")
        d = inspect(p)
        if d.outcome=="committed":
            assert applied
            resolve(p,d)
        elif d.outcome=="clear":
            assert (step=="settle" and sent) or (step=="prepare" and not sent)
        else:
            assert not applied and d.outcome=="pending"
            assert operation(p,b,OID)["state"]=="blocked"
        if not sent or d.outcome=="pending":
            p.freeze()
            p.rotate(p.preview()["plan"])
        if not sent:
            # This frame has never been sent. Deliver it once, only after the fence.
            assert client.peer(*cmd)==[0,[]]
            if step!="data":
                assert p.log.result(ticket)=="conflict"
        result = operation(p,b,OID)
        if action=="register":
            assert result["state"] == ("ready" if sent and applied else
                                       "fenced" if applied else "unobserved")
        else:
            assert result["state"] == ("committed" if applied else "fenced")
        s = Dynamic(p)
        expected = {"register":"absent","add":"active","remove":"draining","exit":"exited"}
        if not applied:
            expected.update(add="joining",remove="active",exit="draining")
        assert s.status(b)==expected[action]
        print("P25 outage", tag.decode(),ticket.id.decode(),result["state"],flush=True)
    return verify, (p,b)


def run():
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        pd,starts = zip(*(stack.enter_context(restartable_tikv()) for _ in range(2)))
        nodes = [stack.enter_context(start()) for start in starts]
        for endpoint in pd:
            split(endpoint)
        db,log = [Endpoint(stack,address) for address in pd]
        loc = probe(Session(root/"probe",log),b"outage")
        for first in range(2):
            cases = [hold(root,db,log,loc,action,step,(i+first)%2==1)
                     for i,(action,step) in enumerate(product(ACTIONS,STEPS))]
            p,b = cases[0][1]
            checks = [(db,p.sites[0].key),(log,p.log.head)]
            values = [peer("BR.GET",k) for peer,k in checks]
            def offline(i):
                peer,k = checks[i]
                reply = peer("BR.GET",k)
                assert isinstance(reply,str) and reply.startswith("-ERR storage"),reply
                fails(ServerError,lambda:operation(p,b,OID))
            for i in (first,1-first):
                crash(nodes[i])
                offline(i)
            for i in (first,1-first):
                nodes[i]=stack.enter_context(starts[i]())
                peer,k=checks[i]
                wait(lambda:peer("BR.GET",k)==values[i],timeout=80)
                if i==first:
                    offline(1-i)
            for verify,_ in cases:
                verify()
        for endpoint in pd:
            assert_boundary(endpoint)
    print("P25 32 interrupted management requests in two overlapping outages passed")


if __name__=="__main__":
    run()
