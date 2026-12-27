"""A raw BR.SET on a P18 queue changes the score without advancing its marker."""
from module import Client as Raw
from p18_control import fixture, control, fails, Isolated
from p18_guard import Relay, publish, OPTIONS, score
from bifrost_evidence import Evidence


def check(root, ports):
    c = control(root, ports)
    c.provision()
    w = Relay(c)
    eid = publish(w.queue)
    assert w.deliver(eid, 90000, **OPTIONS) and score(c) == b"10"
    site = c.sites[1]
    before = c.check()
    with Raw(ports[-1]) as peer:
        assert peer("BR.SET", site.queue.business_key(b"score"), 999) == "OK"
        assert score(c) == b"999" and c.check() == before
        assert Evidence(c).require_consistent() == {eid: "delivered"}
        assert peer("BR.DEL", site.key) == 1
    fails(Isolated, c.check)
    print("P18 raw overwrite without marker advance and subsequent marker deletion reproduced")


if __name__ == "__main__":
    fixture(check)
