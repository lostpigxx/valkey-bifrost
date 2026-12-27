"""Sixteen independent senders race through two real P19 authority entrances."""
from contextlib import ExitStack
from pathlib import Path
import json
import subprocess
import sys

from p23_system import system, Authority, Session, Control, ProtectedQueue, Raw
from p25_operations import begin, change, advance, Dynamic, operation, answer, lost, resolve, inspect
from p21_stream import fails, Unresolved
from bifrost_business import Event
from bifrost_dataset import InFlight
from bifrost_guard import BoundLease
from stack import wait

ACTIONS = ("add", "remove", "exit", "publish", "freeze")


def routes(root, data, log, loc, tag, count=5, create=False):
    root.mkdir(exist_ok=True)
    items = []
    for i in range(count):
        name = tag + bytes([i])
        def q(side):
            return ProtectedQueue(Session(root/(side+name.hex()), data), side.encode()+name)
        authority = Authority(Session(root/("log"+name.hex()), log), name, loc)
        c = Control(authority, q("s"), q("t"), source=b"origin", consumer=b"user"+bytes([i]))
        if create:
            c.provision()
        items.append(c)
    return items


def child(root, i, location, data, log):
    with Raw(data) as db, Raw(log) as control:
        p, a, _, c, d = routes(root/str(i), db, control, location, b"workers")
        s = Dynamic(p)
        action = ACTIONS[i % len(ACTIONS)]
        lease = BoundLease(**{k:bytes.fromhex(v) if isinstance(v,str) else v
                              for k,v in json.loads((root/"lease").read_bytes()).items()})
        if action == "publish":
            call = lambda: s.complete(lease,operation_id=b"job",events=[Event(b"order",bytes([i]))])
        elif action == "freeze":
            call = p.freeze
        else:
            peer = dict(add=d,remove=a,exit=c)[action]
            oid = action.encode()
            approval = operation(p,peer,oid)["approval"]
            call = lambda: advance(p,peer,oid,approval)
        original = p.log._append
        def align(*args, **kwargs):
            p.log._append = original
            (root/f"ready-{i}").touch()
            wait((root/"go").exists, timeout=90)
            return original(*args, **kwargs)
        p.log._append = align
        sent = []
        def record(send, frame):
            if frame[0] == b"BR.APPLYV":
                sent.append(frame[-1])
            return send(frame)
        with answer(p.sites[0].queue.client, record):
            try:
                call()
            except InFlight:
                assert not sent
            else:
                assert len(sent) == int(action != "freeze")
                (root/f"winner-{i}").write_text(action)


def run():
    with system() as (root,db,logs,loc):
        p,a,b,c,d = routes(root/"parent",db[0],logs[0],loc,b"workers",create=True)
        s = Dynamic.enroll(p,[a,b,c])
        s = s.remove(c)
        assert s.queue.enqueue(b"job",b"payload")
        lease = s.queue.claim(b"job",600000)
        (root/"lease").write_text(json.dumps({k:v.hex() if isinstance(v,bytes) else v
                                               for k,v in vars(lease).items()}))
        with answer(d.sites[0].queue.client,lost):
            fails(Unresolved,lambda:s.add(d))
        resolve(d,inspect(d))
        for action, peer in zip(ACTIONS,(d,a,c)):
            begin(p,peer,action.encode(),action)
        start = len(list(p.log.history()))
        with ExitStack() as stack:
            procs = []
            for i in range(16):
                proc = stack.enter_context(subprocess.Popen(
                    [sys.executable,__file__,str(root),str(i),loc,str(db[i%2].port),str(logs[1-i%2].port)]))
                stack.callback(lambda q=proc:q.kill() if q.poll() is None else None)
                procs.append(proc)
            for i,proc in enumerate(procs):
                wait((root/f"ready-{i}").exists,proc,timeout=90)
            (root/"go").touch()
            assert all(q.wait(timeout=120)==0 for q in procs)
        winner, = root.glob("winner-*")
        action = winner.read_text()
        p,a,b,c,d = routes(root/"observer",db[1],logs[1],loc,b"workers")
        tail = [r["event"] for r in p.log.history()][start:]
        if action == "freeze":
            assert tail == [["freeze"]]
            p.rotate(p.preview()["plan"])
        else:
            assert [e[0] for e in tail] == ["prepare","ticket","settled"]
            assert tail[-1][:3] == ["settled",0,True]
        stream = Dynamic(p)
        assert stream.version == 2+int(action in ("add","remove"))
        assert set(stream._chain.decisions) == ({action.encode()} if action in ACTIONS[:3] else set())
        assert (stream.queue.lookup(b"job") is not None) == (action == "publish")
        assert stream.status(d) == ("active" if action == "add" else "joining")
        assert stream.status(c) == ("exited" if action == "exit" else "draining")
        print("P25 16 processes over separate business and control TiKV, sole winner", action)


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run()
    else:
        child(Path(sys.argv[1]),int(sys.argv[2]),sys.argv[3],*map(int,sys.argv[4:]))
