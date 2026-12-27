"""Stop the two TiKV stores after a real credit, before the reply can be recorded."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import crash
from p14_client import ServerError
from p18_resolve import answer, lost, inspect, fails, Unresolved
from p21_independent import publish, CREDIT, MAIL, score
from p23_campaign import settle
from p23_system import flows, Stream, Endpoint, probe, Session
from regions import split, assert_boundary
from stack import restartable_tikv, wait


def scenario(root, stack, pd, reboot):
    data = [Endpoint(stack,pd[0]) for _ in range(2)]
    logs = [Endpoint(stack,pd[1]) for _ in range(2)]
    location = probe(Session(root/"probe",logs[0]),b"outage")
    for index in range(2):
        tag = f"order{index}".encode()
        p,a,b = flows(root,data,logs,location,tag,create=True)
        s = Stream(p)
        eid = publish(s,tag)
        sub = s.subscribe(a)
        lease = sub.claim(eid,600000)
        dest = a.sites[1].queue
        with answer(dest.client,lost):
            ticket = fails(Unresolved,lambda: sub.process(lease,**CREDIT)).ticket
        assert inspect(a).outcome=="committed"
        # Both pre-fault caches have seen a positive value.
        tests = [(dest.client.peer,dest.business_key(b"score"),b"10"),
                 (a.log.client.peer,a.log.head,a.log.client.peer("BR.GET",a.log.head))]
        for peer,key,value in tests:
            assert value and peer("BR.GET",key)==peer("BR.GET",key)==value
        def offline(i):
            peer,key,_ = tests[i]
            reply=peer("BR.GET",key)
            assert isinstance(reply,str) and reply.startswith("-ERR storage"),reply
            fails(ServerError,lambda: inspect(a))
        for i in [index,1-index]:
            reboot(i,False)
            offline(i)
        for i in [index,1-index]:
            reboot(i,True)
            peer,key,value=tests[i]
            wait(lambda:peer("BR.GET",key)==value,timeout=80)
            if i==index:
                offline(1-i)
        assert dest.client.resolve(ticket.id,refresh=True).applied
        p,a,b=flows(root,data,logs,location,tag,reverse=True)
        settle(a)
        s=Stream(p)
        x,y=s.subscribe(a),s.subscribe(b)
        assert x.audit(eid)=="confirmable" and x.resume(lease)
        assert not x.deliver(eid,60000,**CREDIT)
        assert y.deliver(eid,60000,**MAIL)
        assert s.confirm(eid,[a,b],60000)
        assert s.audit(eid,[a,b])=="delivered" and (score(a),score(b))==(b"10",b"25")
        print("Overlapping TiKV loss, first offline and first restored",["business","control"][index],"passed")


if __name__=="__main__":
    with TemporaryDirectory(prefix="p23-outage-") as folder, ExitStack() as stack:
        deployments = [stack.enter_context(restartable_tikv()) for _ in range(2)]
        pd,starts = zip(*deployments)
        nodes = [stack.enter_context(start()) for start in starts]
        for endpoint in pd:
            split(endpoint)

        def reboot(index,up):
            if up:
                nodes[index] = stack.enter_context(starts[index]())
            else:
                crash(nodes[index])

        scenario(Path(folder),stack,pd,reboot)
        for endpoint in pd:
            assert_boundary(endpoint)
