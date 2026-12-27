"""Pinned, active, unverified and too-recent archive files may never be removed."""
from unittest.mock import patch
import os

from contextlib import ExitStack
from module import Client as Raw
from p22_cross import reopen, routes, both, checkpoint, apply, plan, fails, Isolated, ProtectedQueue
from p21_independent import CREDIT, score, publish
from p25_operations import change, operation, Dynamic
from bifrost_retention import retention


def exercise(root,ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        run(root,peers)


def run(root, peers):
    p,a,b = [reopen(c) for c in routes(root,[],peers=peers,queue_type=ProtectedQueue)]
    s = Dynamic.enroll(p,[a])
    change(p,b,b"first","add")
    s = Dynamic(p)
    eid = publish(s,b"paid")
    for c in (a,b):
        assert s.subscribe(c).deliver(eid,60000,**CREDIT)
    assert s.confirm(eid,[a,b],60000)
    p.freeze()
    backup = root/"trusted.c19"
    trusted = checkpoint(p,backup)
    folder = p.log.directory
    def layout(keep):
        apply(p,plan(p,keep=keep)["approval"],keep=keep)
    def dry(**opts):
        return retention(p,backup,trusted,**opts)
    def execute(**opts):
        return dry(approval=dry(**opts)["approval"],**opts)
    layout(4)
    hold = dict(action="hold",name="external")
    first = dry(**hold)
    keep, = first["active"]
    assert not first["remove"]
    execute(**hold)
    layout(None)
    for count in (3,2):
        layout(count)
        layout(None)
    layout(1)
    original = list(p.log.history())
    active, = dry()["active"]
    assert dry(keep=4)["remove"]==[] and len(dry()["remove"])==2
    assert keep not in dry()["remove"] and active not in dry()["remove"]
    fails(Isolated,lambda:retention(p,backup,"0"*64))
    old = dry()["approval"]
    execute(action="release",name="external")
    fails(Isolated,lambda:dry(approval=old))
    approval = dry()["approval"]
    assert len(dry()["remove"])==3
    damaged = folder/(keep+".bf22")
    raw = damaged.read_bytes()
    damaged.write_bytes(raw[:-1])
    fails(Isolated,lambda:dry(approval=approval))
    assert len(list(folder.glob("*.bf22")))==4
    damaged.write_bytes(raw)
    fails(Isolated,lambda:dry(approval=approval))
    approval = dry()["approval"]
    unlink = os.unlink
    def halt(*args,**kwargs):
        unlink(*args,**kwargs)
        raise InterruptedError("power loss after the first unlink")
    with patch("bifrost_retention.os.unlink",halt):
        fails(InterruptedError,lambda:dry(approval=approval))
    p = reopen(p)
    assert list(p.log.history())==original and len(dry()["remove"])==2
    fails(Isolated,lambda:dry(approval=approval))
    assert len(execute()["removed"])==2
    assert list(folder.glob("*.bf22"))==[folder/(active+".bf22")]
    assert dry()["remove"]==[] and list(p.log.history())==original
    p.rotate(p.preview()["plan"])
    fails(Isolated,dry)
    s = Dynamic(p)
    assert operation(p,b,b"first")["effective_version"]==2
    assert s.confirm(eid,[a,b],60000)
    for c in (a,b):
        assert not s.subscribe(c).deliver(eid,60000,**CREDIT) and score(c)==b"10"
    print("P27 pinned and live segments protected, interruption recovered, historical dedup intact")


if __name__=="__main__":
    both(exercise)
