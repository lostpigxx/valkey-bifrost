"""One sealed historical selection, one fresh destination, no original side effects."""
from contextlib import ExitStack
from unittest.mock import patch
from module import Client as Raw

from p21_stream import routes, both, answer, lost, inspect, resolve, Unresolved, fails, Isolated
from p21_independent import CREDIT, score, publish, Pending, Adjust, SetValue, Check, ConditionFailed
from p25_operations import Dynamic, change, ProtectedQueue
from bifrost_replay import plan, create, Replay
from stack import wait


def exercise(root,ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        run(root,peers)


def run(root,peers):
    def group(tag):
        return routes(root,[],peers=peers,tag=tag,queue_type=ProtectedQueue)
    p,a,b = group(b"origin")
    _,shadow,external = group(b"copy")
    s = Dynamic.enroll(p,[a])
    first = publish(s,b"\0first")
    change(p,b,b"add","add")
    s = Dynamic(p)
    second = publish(s,b"second")
    member = s.subscribe(a)
    assert member.deliver(second,60000,changes=[SetValue(b"score",b"5")])
    fails(Pending,lambda:plan(p,external,old=a))
    assert member.deliver(first,60000,**CREDIT)
    change(p,a,b"-","remove")
    change(p,a,b"x","exit")
    before = [c.current() for c in (p,a,b)]
    assert score(a)==b"15"
    new = [(first,[Adjust(b"score",8)],b"\0copy"),(second,[Adjust(b"score",7)],b"")]
    fails(ValueError,lambda:plan(p,shadow,new*2))
    fails(Isolated,lambda:plan(p,b,new))
    fails(ConditionFailed,lambda:plan(p,shadow,[(first,[Check(b"score",b"5")],b"")]))
    code = plan(p,shadow,new)["approval"]
    fails(Isolated,lambda:create(p,shadow,code,list(reversed(new))))
    with answer(shadow.sites[0].queue.client,lost):
        fails(Unresolved,lambda:create(p,shadow,code,new))
    resolve(shadow,inspect(shadow))
    replay = Replay(p,shadow)
    fails(Isolated,lambda:create(p,shadow,code,new))
    with answer(shadow.sites[1].queue.client,lost):
        fails(Unresolved,lambda:replay.step(700))
    assert inspect(shadow).outcome=="committed"
    resolve(shadow,inspect(shadow))
    replay = Replay(p,shadow)
    assert replay.status()["events"][first.hex()]=="confirmable"
    wait(lambda:replay.flow.box.state(replay._check()[1][first][1]).owner is None)
    with patch.object(replay.flow.inbox,"consume",side_effect=AssertionError("second consumption")):
        assert replay.step()["next"]==second.hex()
    assert score(shadow)==b"8"
    with patch.object(replay.flow.inbox,"consume",side_effect=InterruptedError()):
        fails(InterruptedError,lambda:replay.step(700))
    nonce = bytes.fromhex(replay.status()["nonce"])
    fails(Pending,replay.step)
    fails(Isolated,lambda:replay.step(retire=bytes(16)))
    wait(lambda:replay.flow.box.state(replay._check()[1][second][1]).owner is None)
    assert replay.step(retire=nonce)["events"][second.hex()]=="retired"
    assert replay.step()["next"] is None and score(shadow)==b"15"
    # Source commit order would give 5. Target acceptance order must give 15.
    code = plan(p,external,old=a)["approval"]
    copy = create(p,external,code,old=a)
    assert copy.status()["next"] == second.hex()
    assert copy.step()["next"] == first.hex() and score(external)==b"5"
    assert copy.step()["next"] is None and score(external)==b"15"
    end = external.current()
    assert Replay(p,external).step()["next"] is None and external.current()==end
    assert before==[c.current() for c in (p,a,b)] and score(a)==b"15" and score(b) is None
    print("P26 sealed backfill, pending fence, lost credit and acceptance-order SQLite rebuild passed")


if __name__=="__main__":
    both(exercise)
