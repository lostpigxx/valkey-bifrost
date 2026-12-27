"""Race real, journalled freeze and admission control frames from two Valkey nodes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from diagnostics import diagnose
from p4_history import Event, exercise, legal
from p16_history import Session, capture, Prepared
from p19_ledger import Authority, probe, Control, Queue, ROUTE, Relay
from p18_resolve import answer
from regions import split, assert_boundary
from stack import tikv


def step(state, op):
    winner, started, frozen = state
    if op == "snapshot":
        return state, (winner,winner)
    if op == "read-admit":
        return state, started
    if op == "read-freeze":
        return state, frozen
    granted = int(winner==0)
    if op == "admit":
        if started is not None:
            return state, started
        return (winner or 1,granted,frozen),granted
    assert op == "freeze"
    if frozen is not None:
        return state, frozen
    return (winner or 2,started,granted),granted


def stop(send,frame):
    if frame[0] == b"BR.APPLYV":
        raise Prepared(frame)
    return send(frame)


def histories(root, peers, business, rounds=4096):
    initial = (0,None,None)
    for op,value in [("freeze",1),("read-admit",None),("read-admit",0),
                     ("admit",0),("snapshot",(1,0)),("snapshot",(2,2))]:
        assert not legal(initial,[Event(0,1,"admit",1),Event(2,3,op,value)],step)
    rng = Random(1919)
    log_client = Session(root/"control",peers[0])
    loc = probe(log_client,b"stream")
    left, right = Session(root/"left",business), Session(root/"right",business)
    totals = [0,0]
    with ThreadPoolExecutor(4) as pool:
        for i in range(rounds):
            tag = str(i).encode()
            log = Authority(log_client,tag,loc)
            c = Control(log,Queue(left,b"s"+tag),Queue(right,b"t"+tag),**ROUTE)
            c.provision()
            w = Relay(c)
            before = peers[0]("BR.GET",log.head)
            with answer(log.client,stop):
                a = capture(lambda: w.queue.enqueue(b"job",b"data"))
                b = capture(c.freeze)
            assert a[2:4]==b[2:4] and a[6:8]==b[6:8] and a[-1]!=b[-1]
            commands = {"admit":a, "freeze":b, "read-admit":("BR.RESULT",log.head,a[-1]),
                        "read-freeze":("BR.RESULT",log.head,b[-1]),
                        "snapshot":("BR.MGET",log.head,a[6])}
            schedule = ["admit","freeze","snapshot","read-admit","read-freeze","snapshot","admit","freeze"]
            rng.shuffle(schedule)
            with diagnose(peers[0],"P19",f"history/{i}",(log.head,a[-1]),(log.head,b[-1])):
                calls = exercise(peers,pool,commands,schedule,("snapshot","read-admit","read-freeze","snapshot"))
                seen, timeline = {}, []
                for call in calls:
                    op, value = call.op, call.reply
                    if op == "snapshot":
                        value = ([before,a[5],b[5]].index(value[0]),[None,a[9],b[9]].index(value[1]))
                    elif value is not None:
                        name = op.removeprefix("read-")
                        assert (isinstance(value,list) and len(value)==2 and value[0] in (0,1)
                                and len(value[1])==2*value[0]), (i,op,repr(value)[:160],schedule,
                                                               [(c.op,repr(c.reply)[:30]) for c in calls])
                        assert seen.setdefault(name,value)==value
                        value = value[0]
                    timeline.append(call._replace(reply=value))
                assert len(timeline)==16 and legal(initial,timeline,step),(i,timeline)
                win = seen["admit"][0]
                assert win+seen["freeze"][0]==1
                state = c.current()[0]
                assert (state["mode"],bool(state["sides"][0]["pending"])) == (("active",True) if win else ("frozen",False))
                assert business("BR.GET",w.queue._keys(b"job")[0]) is None
            totals[win]+=1
            if i%512 == 511:
                print("Authority histories",i+1,totals)
    assert all(totals)
    print("Control seed 1919 histories",rounds,"events",rounds*16,"linearizable",totals)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p19-history-") as folder, tikv() as pd, ExitStack() as stack:
        split(pd)
        ports = [stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=64")) for _ in range(2)]
        peers = [stack.enter_context(Raw(ports[i%2])) for i in range(4)]
        memory = stack.enter_context(valkey("backend=memory"))
        histories(Path(folder),peers,stack.enter_context(Raw(memory)))
        assert_boundary(pd)
