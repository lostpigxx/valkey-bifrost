"""Outstanding events from earlier rosters do not block a new publication or disappear."""
from contextlib import ExitStack

from p21_stream import Raw, routes, both, fails, Isolated, PEOPLE, Stream
from p21_independent import publish, CREDIT, MAIL, score, Pending
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue
from bifrost_evidence import Evidence


def check(root,ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        exercise(root,peers)


def exercise(root,peers):
    p,a,b,c = routes(root,[],peers=peers,queue_type=ProtectedQueue,consumers=(*PEOPLE,b"late"))
    s = Stream.enroll(p,[b,a])
    first = publish(s,b"A")
    assert s.subscribe(a).deliver(first,60000,**CREDIT)
    v1 = Dynamic.upgrade(p,[a,b])
    v2 = v1.add(c)
    second = publish(v2,b"B")
    v3 = v2.remove(b)
    third = publish(v3,b"C")
    assert [v3.version_of(e) for e in (first,second,third)]==[1,2,3]
    assert set(v3.subscribe(b).pending())=={first,second}
    assert set(v3.subscribe(c).pending())=={second,third}
    for eid, wrong in ((first,[a,c]),(second,[a,b]),(third,[a,b,c]),(third,[a,a])):
        fails(Isolated,lambda:v3.report(eid,wrong))
        fails(Isolated,lambda:v3.confirm(eid,wrong,60000))
    fails(Pending,lambda:v3.confirm(first,[a,b],60000))
    fails(Isolated,lambda:v3.subscribe(c).deliver(first,60000,**CREDIT))
    fails(Isolated,lambda:v3.subscribe(b).deliver(third,60000,**CREDIT))
    for eid, group in ((third,[a,c]), (second,[a,b,c]), (first,[a,b])):
        for person in group:
            options = MAIL if person is b else CREDIT
            assert bool(v3.subscribe(person).deliver(eid,60000,**options)) == (eid!=first or person is not a)
        assert v3.report(eid,group)=={x.consumer:"delivered" for x in group}
        if eid==first:
            assert v3.exit(b)
        assert v3.confirm(eid,reversed(group),60000)
        before = [q.current() for q in (p,a,b,c)]
        assert v3.audit(eid,group)=="delivered" and v3.confirm(eid,group,60000)
        assert before==[q.current() for q in (p,a,b,c)]
    assert {first,second,third}==Evidence(p).confirmed and not list(v3.pending())
    assert (score(a),score(b),score(c)) == (b"30",b"50",b"20")
    assert Dynamic.upgrade(p,[b,a]).version==3
    print("P24 orders C B A confirmed in reverse, historical identity and two-phase exit passed")


if __name__=="__main__":
    both(check)
