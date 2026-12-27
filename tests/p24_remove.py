"""Stop new work without transferring old responsibilities to other members."""
from p21_stream import routes, both, fails, Isolated
from p21_publish import publish
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue


def check(root, ports):
    p,a,b = routes(root,ports,queue_type=ProtectedQueue)
    s = Dynamic.enroll(p,[a,b])
    old = publish(s, b"\0before")
    current = s.remove(b)
    after = publish(current, b"\0after")
    assert current.version == 2 and current.status(b) == "draining"
    assert current.roster(after)==(a.consumer,) and current.roster(old)==s.consumers
    before = p.current()
    fails(Isolated,lambda:s.remove(a))
    fails(Isolated,lambda:current.remove(b))
    fails(Isolated,lambda:current.add(b))
    fails(ValueError,lambda:current.remove(a))
    assert p.current()==before
    assert set(current.pending())=={old,after}
    print("P24 old obligations retained, stale removal, duplicate identity and last removal rejected")


if __name__=="__main__":
    both(check)
