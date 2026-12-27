"""Approval, provenance, interruption and operation identity across later rosters."""
from p21_stream import both, routes, fails, Isolated, answer, lost, inspect, resolve, Unresolved
from p21_publish import publish
from p21_independent import CREDIT, Pending
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue
from bifrost_business import OperationConflict
from bifrost_managed import proposal, register, operation, advance


def begin(p, c, oid, verb):
    plan = proposal(p, c, oid, verb)
    return register(p, c, oid, verb, plan["approval"])


def change(p, c, oid, verb):
    current = begin(p, c, oid, verb)
    return advance(p, c, oid, current["approval"])


def check(root, ports):
    p, a, b = routes(root, ports, queue_type=ProtectedQueue)
    s = Dynamic.enroll(p, [a])
    oid = b"\0add\xff"
    assert operation(p,b,oid)["state"] == "unobserved"
    for bad in (b"", bytes(65)):
        fails(ValueError, lambda: proposal(p,b,bad,"add"))
    fails(Isolated, lambda: register(p,b,oid,"add","wrong"))
    with answer(p.sites[0].queue.client, lost):
        fails(Unresolved, lambda: begin(p,b,oid,"add"))
    assert operation(p,b,oid)["state"] == "blocked"
    resolve(p,inspect(p))
    draft = operation(p,b,oid)
    assert draft["state"] == "ready"
    fails(OperationConflict, lambda: register(p,a,oid,"add",""))
    fails(OperationConflict, lambda: register(p,b,oid,"remove",""))
    with answer(b.sites[0].queue.client, lost):
        fails(Unresolved, lambda: advance(p,b,oid,draft["approval"]))
    assert operation(p,b,oid)["routes"][1]["outcome"] == "committed"
    resolve(b,inspect(b))
    assert s.status(b) == "joining"
    other = begin(p,b,b"competing","add")
    fails(Isolated, lambda: advance(p,b,oid,draft["approval"]))
    approved = operation(p,b,oid)["approval"]
    with answer(p.sites[0].queue.client, lost):
        fails(Unresolved, lambda: advance(p,b,oid,approved))
    assert operation(p,b,oid)["routes"][0]["outcome"] == "committed"
    resolve(p,inspect(p))
    assert operation(p,b,b"competing")["state"] == "conflict"
    fails(Isolated, lambda: advance(p,b,b"competing",other["approval"]))
    eid = publish(Dynamic(p),b"published")
    assert change(p,b,b"drop","remove")["effective_version"] == 3
    draft = begin(p,b,b"exit","exit")
    fails(Pending, lambda: advance(p,b,b"exit",draft["approval"]))
    assert Dynamic(p).subscribe(b).deliver(eid,60000,**CREDIT)
    assert advance(p,b,b"exit",operation(p,b,b"exit")["approval"])["state"] == "committed"
    start = [r.current() for r in (p,b)]
    for status in (operation(p,b,oid), register(p,b,oid,"add",""), advance(p,b,oid,approved)):
        assert status["effective_version"] == 2 and status["version"] == 3
        assert status["status"] == "exited" and status["state"] == "committed"
    assert start == [r.current() for r in (p,b)]
    print("P25 plan, join, decision loss, conflicts, exit and read-only original version passed")


if __name__ == "__main__":
    both(check)
