"""Leases and pending aggregate attempts remain tied to an older event."""
from contextlib import ExitStack

from p21_stream import routes, both, fails, Isolated, lost, answer, Unresolved, inspect, resolve, Raw
from p21_independent import CREDIT, MAIL, score, Pending, LostLease, publish
from p18_guard import intercept
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue
from stack import wait


def check(root,ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        exercise(root,ports,peers)


def exercise(root,ports,peers):
    p,a,b = routes(root,[],peers=peers,queue_type=ProtectedQueue,external=False)
    s = Dynamic.enroll(p,[a,b])
    eid = publish(s)
    x,y = s.subscribe(a),s.subscribe(b)
    first = x.claim(eid,60000)
    renewed = x.renew(first,60000)
    fails(LostLease, lambda:y.process(renewed,**MAIL))
    fails(LostLease, lambda:x.process(first,**CREDIT))
    x.nack(renewed)
    # Materialize first so that the lost reply is the lease itself.
    with answer(a.sites[0].queue.client,lost):
        ticket=fails(Unresolved, lambda:x.claim(eid,60000)).ticket
    assert inspect(a).outcome=="committed"
    resolve(a,inspect(a))
    removed = s.remove(a)
    grant = removed.subscribe(a).recover(eid,ticket)
    assert grant and y.deliver(eid,60000,**MAIL)
    assert x.process(grant,**CREDIT)
    assert removed.exit(a)
    frame = intercept(p.sites[1],lambda:removed.confirm(eid,[a,b],3000))
    assert inspect(p).outcome=="pending"
    p.freeze()
    p.rotate(p.preview()["plan"])
    fresh = Dynamic(p)
    assert fresh.version==2 and fresh.version_of(eid)==1
    wait(lambda:fresh.queue.outbox.state(eid).owner is None)
    nonce = fresh.attempt(eid).nonce
    fails(Isolated,lambda:fresh.retire(eid,[b],nonce,60000))
    fails(Isolated,lambda:fresh.retire(eid,[a,b],b"wrong",60000))
    fails(Pending,lambda:fresh.confirm(eid,[a,b],60000))
    assert not fresh.retire(eid,[a,b],nonce,60000)
    assert fresh.audit(eid,[a,b])=="retired"
    with Raw(ports[-1]) as peer:
        assert peer(*frame)==[0,[]]
    assert fresh.confirm(eid,[b,a],60000) and not list(fresh.pending())
    assert (score(a),score(b))==(b"10",b"25")
    print("P24 old delivery lease, original ID recovery, fenced aggregate and historical proof passed")


if __name__=="__main__":
    both(check)
