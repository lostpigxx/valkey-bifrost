"""Pure codec, single-step validation and corrupt or divergent histories."""
from dataclasses import replace
from p14_client import fails
from bifrost_versions import Timeline, Isolated


def identity(i, name=None):
    def endpoint(j):
        return (b"bfq20:"+str(2*j).zfill(12).encode()).hex()
    return ["00", (name or i.to_bytes(5,"big")).hex(), endpoint(2*i), endpoint(2*i+1),
            f"{2*i+1:032x}",f"{2*i+2:032x}"]


def check():
    p,a,b,c = map(identity,range(4))
    t = Timeline(p)
    fails(ValueError,lambda:t.propose([]))
    fails(ValueError,lambda:t.propose([a,a]))
    fails(ValueError,lambda:t.propose([identity(i) for i in range(1,130)]))
    assert len(Timeline(p).observe(t.propose(identity(i) for i in range(1,129))).members)==128
    assert t.binding(b"")==1
    first = t.propose([a,b])
    assert first == t.propose([b,a])
    v1 = t.observe(first)
    v2 = t.propose([a,b,c])
    for idx in range(len(v2.result)):
        data = bytearray(v2.result)
        data[idx] ^= 1
        fails(Isolated,lambda:t.observe(replace(v2,result=bytes(data))))
        assert t.head==v1.token
    for invalid in (first, t.propose([b,c]), t.propose([a,b])):
        fails(Isolated,lambda:t.observe(invalid))
    fails(Isolated, lambda: Timeline(p).observe(v2))
    assert t.observe(v2).number==2
    fails(Isolated, lambda: t.binding(v1.token))
    fails(Isolated, lambda: t.binding(b""))
    t.observe(t.propose([a,c]))
    new = identity(4, bytes.fromhex(b[1]))
    fails(Isolated,lambda:t.observe(t.propose([a,c,new])))
    exit_record=t.exit_record(b)
    t.observe(exit_record)
    fails(Isolated,lambda:t.observe(exit_record))
    fails(Isolated,lambda:t.observe(t.propose([a,b,c])))
    t.observe(t.propose([a,c,new]))
    assert (t.status(b),t.status(new))==("exited","active")
    print("Canonical chain, boundaries 1..128, exit and",len(v2.result),"corrupt bytes passed")


if __name__=="__main__":
    check()
