"""Exercise all 128 real subscription routes, including a rejected 129th."""
from contextlib import ExitStack

from p21_stream import routes, both, fails, Raw, Isolated
from p21_independent import publish, CREDIT, score, Pending
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue


def check(root,ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        names = [b"\0\xff"+bytes([i]) for i in range(129)]
        producer,*controls = routes(root,[],consumers=names,queue_type=ProtectedQueue,
                                    peers=peers, external=False)
        group, spare = controls[:-1],controls[-1]
        s = Dynamic.enroll(producer,group[:-1])
        initial = publish(s,b"before")
        s = s.add(group[-1])
        before = producer.current(),spare.current()
        fails(ValueError,lambda:s.add(spare))
        assert before==(producer.current(),spare.current()) and s.status(spare)=="absent"
        assert len(s.roster(initial))==127
        fails(Isolated,lambda:s.subscribe(group[-1]).claim(initial,60000))
        current = publish(s,b"full")
        assert s.roster(current)==s.consumers==tuple(names[:128])
        for i,c in enumerate(group):
            if i==127:
                fails(Isolated,lambda:s.confirm(current,group[:-1],60000))
                fails(Pending,lambda:s.confirm(current,group,60000))
            assert s.subscribe(c).deliver(current,60000,**CREDIT)
            assert score(c)==b"10"
        assert s.confirm(current,group[::-1],60000)
        assert s.audit(current,group)=="delivered"
        assert list(s.pending())==[initial] and score(spare) is None
        print("P24 128 actual subscribers reconciled, 129th unchanged and old roster retained")


if __name__=="__main__":
    both(check)
