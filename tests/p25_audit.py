"""Audit the original three versions and detect a changed credit even with intact receipts."""
from contextlib import closing
from p21_stream import routes, both, fails, Isolated
from p21_independent import publish, CREDIT, MAIL
from p25_operations import change, Dynamic, ProtectedQueue
from bifrost_audit import check


def exercise(root, ports):
    p,a,b = routes(root, ports, queue_type=ProtectedQueue)
    s = Dynamic.enroll(p, [a])
    first = publish(s,b"first")
    change(p,b,b"+","add")
    s = Dynamic(p)
    second = publish(s,b"second")
    assert s.subscribe(a).deliver(second,60000,**CREDIT)
    assert s.subscribe(b).deliver(second,60000,**MAIL)
    change(p,b,b"-","remove")
    change(p,b,b"x","exit")
    s = Dynamic(p)
    third = publish(s,b"third")
    assert s.confirm(second,[b,a],60000)
    for missing in ([a], [b], [a,b,b]):
        fails(Isolated, lambda: check(p,missing))
    now = [r.current() for r in (p,a,b)]
    ok = check(p,[a,b])
    assert [r["version"] for r in ok["history"]] == [1,2,3]
    assert [r["event"] for r in ok["history"]] == [e.hex() for e in (first,second,third)]
    assert [r["status"] for r in ok["history"]] == ["new","delivered","new"]
    assert sorted(r["credited"] for r in ok["members"].values()) == [1,1]
    db = b.sites[1].inbox
    with closing(db._connect()) as sql, sql:
        assert sql.execute("UPDATE relay_data SET value=?", (b"12",)).rowcount == 1
    fails(Isolated, lambda: check(p,[a,b]))
    assert now == [r.current() for r in (p,a,b)]
    print("P25 original rosters, incomplete inventory and foreign balance rejected")


if __name__ == "__main__":
    both(exercise)
