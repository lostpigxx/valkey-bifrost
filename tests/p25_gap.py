"""Negative control. Current membership alone cannot identify a management request."""
from p21_stream import both, routes, fails, Isolated, answer, lost, inspect, resolve, Unresolved
from p21_publish import publish
from p21_independent import Pending
from bifrost_dynamic import Dynamic
from bifrost_members import plan
from bifrost_p20 import ProtectedQueue


def check(root, ports):
    p, a, b = routes(root, ports, queue_type=ProtectedQueue)
    s = Dynamic.enroll(p, [a])
    first = plan(s, b, "add")
    with answer(b.sites[0].queue.client, lost):
        fails(Unresolved, lambda: s.add(b))
    resolve(b, inspect(b))
    assert s.status(b) == "joining" and b.consumer not in s.consumers
    assert plan(s, b, "add")["approval"] != first["approval"]
    s = s.add(b)
    before = p.current()
    assert s.add(b) is s and p.current() == before
    # An unrelated caller got the same successful return. There is no
    # operation ID in this P24 result to prove which caller won.
    eid = publish(s, b"before-remove")
    t = s.remove(b)
    fails(Isolated, lambda: s.remove(b))
    fails(Pending, lambda: t.exit(b))
    assert t.roster(eid) == s.consumers
    print("P25 old approval invalidated, indistinguishable add return and unsafe exit blocked")


if __name__ == "__main__":
    both(check)
