"""Changing an active name requires actual past confirmations and fresh datasets."""
from p21_stream import routes, both, fails, Isolated, PEOPLE, answer, lost, Unresolved, inspect, resolve
from p21_independent import publish, CREDIT, MAIL, score, Pending
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue


def check(root,ports):
    p,a,b = routes(root,ports,queue_type=ProtectedQueue)
    _,replacement = routes(root,ports,queue_type=ProtectedQueue,tag=b"other",consumers=PEOPLE[:1])
    s=Dynamic.enroll(p,[a,b])
    first=publish(s,b"old")
    member=s.subscribe(a)
    h=member.claim(first,60000)
    removed=s.remove(a)
    middle=publish(removed,b"between")
    fails(Isolated,lambda:member.deliver(middle,60000,**MAIL))
    fails(Pending,lambda:removed.exit(a))
    fails(Isolated,lambda:removed.exit(b))
    fails(Isolated,lambda:removed.add(replacement))
    assert set(member.pending())=={first}
    assert member.process(h,**CREDIT)
    assert not list(member.pending())
    with answer(p.sites[0].queue.client,lost):
        ticket=fails(Unresolved,lambda:removed.exit(a)).ticket
    assert p.sites[0].queue.client.resolve(ticket.id).applied
    resolve(p,inspect(p))
    before=p.current()
    assert removed.exit(a) and p.current()==before
    assert removed.status(a)=="exited" and removed.status(replacement)=="absent"
    current=removed.add(replacement)
    assert current.version==3 and current.status(a)=="exited" and current.status(replacement)=="active"
    again=publish(current,b"after")
    assert current.roster(first)==current.roster(again)==s.consumers
    fresh=current.subscribe(replacement)
    assert list(fresh.pending())==[again]
    for eid in (first,middle):
        fails(Isolated,lambda:fresh.claim(eid,60000))
    fails(Isolated,lambda:fresh.process(h,**MAIL))
    fails(Isolated,lambda:member.claim(again,60000))
    assert fresh.deliver(again,60000,**MAIL)
    assert member.lookup(first) and not member.deliver(first,60000,**CREDIT)
    assert (score(a),score(replacement))==(b"10",b"25")
    print("P24 pending lease, independent drain, lost exit and name reuse passed")


if __name__=="__main__":
    both(check)
