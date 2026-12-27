"""Intact prior entries or well-formed foreign metadata cannot supersede the ledger."""
from dataclasses import replace

from p21_stream import routes, both, fails, Stream, Isolated
from p21_publish import Event, publish
from bifrost_dynamic import Dynamic
from bifrost_versions import _op
from bifrost_business import encode
from bifrost_p20 import ProtectedQueue


def change(q,key,value):
    _, token = q.client.read("BR.GETV", key)
    update = ("DEL",) if value is None else ("SET",value)
    assert q.client.applyv((key,token,*update),label=b"damage").applied


def check(root,ports):
    p,a,b = routes(root,ports,queue_type=ProtectedQueue)
    v1 = Dynamic.enroll(p,[a])
    old = publish(v1)
    s = v1.add(b)
    q = s.queue
    new = publish(s,b"new")
    assert q.enqueue(b"ready",b"ready")
    lease = q.claim(b"ready",120000)
    head=q.prefix+b"head24"
    for key,wrong in ((head, v1._active.token), (head,None),
                      (q._operation_key(_op(1)),None),
                      (q._keys(_op(1))[3],s._active.record.result)):
        original=q.client.read("BR.GETV",key)[0]
        change(q,key,wrong)
        before=p.current()
        fails(Isolated,lambda:Dynamic(p))
        fails(Isolated,lambda:Stream(p))
        fails(Isolated,lambda:s.version_of(old))
        fails(Isolated,lambda:q.complete(lease,operation_id=b"job",events=(Event(b"e",b""),)))
        assert p.current()==before and q.lookup(b"job") is None
        change(q,key,original)
    # A fully canonical B24 record with the other version still disagrees with
    # the independently committed business request.
    entry=q.lookup(b"new")
    key=q._operation_key(b"new")
    change(q,key,encode(replace(entry,membership=v1._active.token)))
    for call in (lambda:s.roster(new),lambda:s.subscribe(a).claim(new,60000),
                 lambda:s.confirm(new,[a],60000)):
        fails(Isolated,call)
    change(q,key,encode(entry))
    assert s.version_of(new)==2 and s.version_of(old)==1
    for i,dead in enumerate((False,True)):
        p1,a1,b1 = routes(root,ports,tag=b"old"+bytes([i]),queue_type=ProtectedQueue)
        fixed = Stream.enroll(p1,[a1,b1])
        assert fixed.queue.enqueue(_op(3),b"reserved",limit=1)
        if dead:
            fixed.queue.nack(fixed.queue.claim(_op(3),60000))
        before = p1.current()
        fails(Isolated,lambda:Dynamic.upgrade(p1,[a1,b1]))
        assert before==p1.current() and Stream(p1).consumers==fixed.consumers
    print("P24 rollback, missing versions, wrong event binding and reserved P21 jobs rejected")


if __name__=="__main__":
    both(check)
