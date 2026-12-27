"""Joining is a durable reservation. Only activation affects new publications."""
from p21_stream import routes, both, fails, Isolated, answer, lost, Unresolved, inspect, resolve
from p21_publish import publish
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue
from bifrost_dataset import InFlight


def check(root,ports):
    p,a,b = routes(root,ports,queue_type=ProtectedQueue)
    s = Dynamic.enroll(p,[a])
    old = publish(s,b"before")
    assert s.status(b)=="absent"
    with answer(b.sites[0].queue.client,lost):
        ticket=fails(Unresolved,lambda:s.add(b)).ticket
    fails(InFlight,lambda:s.status(b))
    assert inspect(b).outcome=="committed"
    assert b.sites[0].queue.client.resolve(ticket.id).applied
    resolve(b,inspect(b))
    assert s.status(b)=="joining"
    during = publish(s,b"during")
    assert s.roster(old)==s.roster(during)==(a.consumer,)
    stale = s.queue
    assert stale.enqueue(b"cut",b"v")
    lease = stale.claim(b"cut",60000)
    with answer(p.sites[0].queue.client,lost):
        ticket=fails(Unresolved,lambda:s.add(b)).ticket
    assert inspect(p).outcome=="committed"
    assert p.sites[0].queue.client.resolve(ticket.id).applied
    resolve(p,inspect(p))
    now=Dynamic(p)
    assert now.version == 2 and now.status(b)=="active"
    before = p.current()
    from bifrost_business import Event
    args=dict(operation_id=b"cut",events=[Event(b"ok",b"v")])
    fails(Isolated,lambda:s.complete(lease,**args))
    assert now.add(b) is now and before == p.current()
    now.complete(lease,**args)
    eid=now.queue.outbox.event_id(b"cut",0)
    assert now.version_of(eid)==2 and now.roster(eid)==(a.consumer,b.consumer)
    assert now.version_of(old)==now.version_of(during)==1
    print("P24 missing join and activation replies settled; old, joining and new versions passed")


if __name__=="__main__":
    both(check)
