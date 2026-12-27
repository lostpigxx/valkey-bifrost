"""The activation and publication CAS must also cover clients paused before prepare."""
from p21_stream import routes, both, Stream, fails, Isolated, answer, lost, Unresolved, inspect, resolve
from p21_publish import publish, Event, Adjust, ConditionFailed, OperationConflict
from bifrost_business import encode, decode, InvalidRecord
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue


def check(root, ports):
    p,a,b = routes(root,ports,queue_type=ProtectedQueue)
    s = Stream.enroll(p,[a,b])
    old = publish(s)
    legacy = s.queue
    job = b"paused"
    assert legacy.enqueue(job, b"paid")
    lease = legacy.claim(job, 120000)
    apply = legacy.client.applyv
    events = (Event(b"p",b"\0"), Event(b"a",b"\xff"))
    ready = []
    def pause(*terms, **kw):
        ready.append(Dynamic.upgrade(p,[a,b]))
        return apply(*terms, **kw)
    legacy.client.applyv = pause
    fails(ConditionFailed,lambda:s.complete(lease,operation_id=job,events=events))
    assert ready and not legacy.lookup(job)
    fails(Isolated,lambda:Stream(p))
    fails(Isolated,lambda:legacy.enqueue(b"\0p24:v:"+(2).to_bytes(8,"big"),b"stale"))
    fails(Isolated,lambda:s.complete(lease,operation_id=job,events=events))
    current = ready[0]
    assert current.version_of(old)==1
    q = current.queue
    before = p.current()
    for bad in (b"\0p24:v:",b"\0p24:exit:"):
        fails(ValueError,lambda:q.enqueue(bad,b"bad"))
        fails(ValueError,lambda:q.complete(lease,operation_id=bad,events=events))
    fails(ValueError,lambda:q.complete(lease,operation_id=job,events=events,changes=[Adjust(b"x",1)]))
    assert before == p.current()
    frames = []
    def withhold(send, frame):
        if frame[0]==b"BR.APPLYV":
            frames.append(frame)
        return lost(send, frame)
    with answer(p.sites[0].queue.client,withhold):
        t = fails(Unresolved,lambda:q.complete(lease,operation_id=job,events=events)).ticket
    assert len(frames)==1 and int(frames[0][1])==12 and q.prefix+b"head24" in frames[0]
    diagnosis = inspect(p)
    assert diagnosis.outcome=="committed"
    resolve(p,diagnosis)
    saved = q.recover_complete(t)
    assert saved.membership == current._active.token and saved.events == events
    assert q.complete(lease,operation_id=job,events=events) == saved
    fails(OperationConflict,lambda:q.complete(lease,operation_id=job,events=events[::-1]))
    for bad in (encode(saved)[:-1], encode(saved).replace(b"B24",b"B16")):
        fails(InvalidRecord,lambda:decode(job,bad))
    assert current.roster(old)==current.consumers
    for i in (0,1):
        assert current.version_of(q.outbox.event_id(job,i))==1
    print("P24 fenced paused P21, checked 12 keys, recovered two events and original version")


if __name__=="__main__":
    both(check)
