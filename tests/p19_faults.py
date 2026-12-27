"""Every shared control transition at seven real commit gates plus loss of quorum."""
from binascii import crc_hqx
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from module import valkey, Client as Raw
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import interrupt, run, stopped, leader as primary
from p14_client import ServerError
from replicas import business, replicated
from stack import wait
from p16_faults import Expect
from p16_history import Session, capture, Prepared
from p18_resolve import answer
from p19_ledger import worker, Relay, Authority, probe, Isolated, fails
from bifrost_authority import LOADING
from bifrost_control import Ledger
from bifrost_transfer import checkpoint, install
from regions import split, assert_boundary
from stack import tikv

KINDS = ("enroll","activate","prepare","ticket","settled","conflict","freeze","rotate",
         "source","target","reopen","stage","installed")


def setup(root,warm,biz,tag,op):
    client = Session(root/"control",warm)
    log = Authority(client,tag,probe(client,tag))
    c = worker(root,[biz],log,tag)
    # Use a separate, ordinary key in this slot for a materialized primary.
    assert warm("BR.SET",log.prefix[:-1]+b"-warm",b"1")=="OK"
    if op in ("stage","installed"):
        original = worker(root,[biz],Ledger(root/(tag.hex()+".local")),tag)
        original.provision()
        original.freeze()
        path = root/(tag.hex()+".image")
        pin = checkpoint(original,path)
    elif op not in ("enroll","activate"):
        c.provision()
        w = Relay(c)
        if op in ("rotate","source","target","reopen"):
            c.freeze()
            plan = c.preview()["plan"]
        if op=="conflict":
            key = w.queue._keys(b"x")[0]
            stale = w.queue.client.read("BR.GETV",key)[1]
            assert w.queue.enqueue(b"x",b"v")
    sent = []
    pos = dict(activate=2,ticket=2,settled=3,conflict=3,source=2,target=3,reopen=4,installed=4)
    # SQLite checkpoint contains three entries: enroll, activated and freeze.
    def stop(send, frame):
        if frame[0]==b"BR.APPLYV":
            sent.append(frame)
            if len(sent)==pos.get(op,1):
                raise Prepared(frame)
        return send(frame)
    def issue():
        if op in ("stage","installed"):
            install(c,path,pin)
        elif op in ("enroll","activate"):
            c.provision()
        elif op=="freeze":
            c.freeze()
        elif op in ("rotate","source","target","reopen"):
            c.rotate(plan)
        elif op=="conflict":
            w.queue.client.applyv((key,stale,"SET",b"bad"),label=b"cas")
        else:
            w.queue.enqueue(b"job",b"v")
    with answer(client,stop):
        cmd = capture(issue)
    ticket = next(t for t in client.pending() if t.id==cmd[-1])
    assert int(cmd[1])==2 and cmd[2]==log.head and cmd[5].endswith(ticket.label)
    before = warm("BR.MGETV",cmd[2],cmd[6])
    assert before[1][0] is None
    return log,cmd,ticket,before


def verify(warm,fresh,case,committed):
    log,cmd,ticket,before = case
    status = fresh("BR.RESULT",log.head,ticket.id,"WITHSTATUS")
    rows = fresh("BR.MGETV",log.head,cmd[6])
    assert rows == warm("BR.MGETV",log.head,cmd[6])
    for key,row in zip((log.head,cmd[6]),rows):
        assert warm("BR.GET",key)==row[0]
    if committed:
        assert status==[b"COMMITTED",[1,[r[1] for r in rows]]]
        assert [r[0] for r in rows]==[cmd[5],cmd[9]]
        assert log.result(ticket)=="committed"
    else:
        assert rows==before and status==[b"MISSING",None]
        assert log.result(ticket)=="pending"
    if rows[0][0] and not rows[0][0].startswith(LOADING):
        assert log.snapshot()[0]==list(log.history())[-1]
    else:
        fails(Isolated,log.snapshot)


def matrix(root,pd,biz,warm,fresh):
    used, delayed = set(), []
    for i,point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i==1:
            split(pd)
        for j,op in enumerate(KINDS):
            tag = f"{i}-{j}".encode()
            while (slot := crc_hqx(b"bfc19:"+tag.hex().encode(),0)%16384) in used:
                tag += b"x"
            used.add(slot)
            case = setup(root,warm,biz,tag,op)
            print("inject",point,op)
            inject(pd,point,case[1],Expect(2,True))
            if point in BEFORE:
                delayed.append((point,op,case))
                deadline = time.monotonic()+21
            else:
                verify(warm,fresh,case,True)
                print(point,op,"passed")
    time.sleep(max(0,deadline-time.monotonic()))
    for point,op,case in delayed:
        verify(warm,fresh,case,False)
        print(point,op,"passed")
    assert_boundary(pd)
    assert len(used)==91 and len(delayed)==39
    print("91 control commit boundaries passed")


def quorum(pd,api,nodes,warm,majority,env):
    root,biz = env
    op = "ticket" if majority else "freeze"
    if majority:
        tag = b"outage"
        client = Session(root/"quorum",warm)
        authority = Authority(client,tag,probe(client,tag))
        c = worker(root,[biz],authority,tag)
        c.provision()
        q = Relay(c).queue
        victim = primary(api)
        pair = [nodes[victim],next(node for i,node in nodes.items() if i!=victim)]
        with stopped(pair):
            fails((ServerError,OSError),lambda: q.enqueue(b"unavailable",b"bad"))
        wait(lambda: replicated(business(api),nodes),timeout=90)
        assert q.state(b"unavailable").payload is None
        assert len(list(authority.history()))==2
        print("No admission without a control quorum")
    case = setup(root,warm,biz,op.encode(),op)
    log,cmd,ticket,_ = case
    leader,reply = interrupt(pd,api,nodes,warm,majority,cmd,("BR.GET",log.head),Expect(2,True))
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
        fresh.conn.settimeout(25)
        result = fresh("BR.RESULT",log.head,ticket.id,"WITHSTATUS")[0]
        assert result==b"COMMITTED" or reply!=Expect(2,True)
        verify(warm,fresh,case,result==b"COMMITTED")
        print("Control quorum",op,leader,result,"passed")


if __name__=="__main__":
    with TemporaryDirectory(prefix="p19-faults-") as tmp, valkey("backend=memory") as biz:
        root = Path(tmp)
        with tikv() as pd, valkey(f"pd_endpoints={pd}","cache_entries=128") as a, \
                valkey(f"pd_endpoints={pd}") as b, Raw(a) as warm, Raw(b) as fresh:
            matrix(root,pd,biz,warm,fresh)
        run((root,biz),scenario=quorum)
