"""Crash four managed transitions on both sides of the shared control protocol."""
from binascii import crc_hqx
from contextlib import ExitStack
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from diagnostics import diagnose
from module import Client as Raw, valkey
from p4_commit import BEFORE, AFTER, inject
from p16_faults import Expect
from p16_history import Prepared, capture
from p19_ledger import probe
from p16_model import Session
from p25_workers import routes
from p25_operations import (Dynamic, operation, begin, register, proposal, advance,
                            answer, inspect, resolve)
from regions import split, assert_boundary
from stack import tikv

ACTIONS = ("register", "add", "remove", "exit")
STEPS = ("prepare", "ticket", "data", "settle")
OID = b"move\0\xff"


def scenario(root, data, log, loc, tag, action):
    p,a,b = routes(root, data, log, loc, tag, count=3, create=True)
    s = Dynamic.enroll(p, [a,b] if action in ("remove","exit") else [a])
    if action == "exit":
        s.remove(b)
    if action == "register":
        code = proposal(p,b,OID,"add")["approval"]
        call = lambda: register(p,b,OID,"add",code)
    else:
        code = begin(p,b,OID,action)["approval"]
        call = lambda: advance(p,b,OID,code)
    return p,b,call


def target(p, step):
    if step == "data":
        return p.sites[0].queue.client, 1
    return p.log.client, {"prepare":1, "ticket":2, "settle":3}[step]


def unique(used, tag):
    while True:
        slots = {crc_hqx(b"bfq20:"+(side+tag+bytes([i])).hex().encode(),0)%16384
                 for side in (b"s",b"t") for i in range(3)}
        slots.update(16384+crc_hqx(b"bfc19:"+(tag+bytes([i])).hex().encode(),0)%16384
                     for i in range(3))
        if len(slots) == 9 and not used.intersection(slots):
            used.update(slots)
            return tag
        tag += b"x"


def prepare(root, stores, loc, used, point, action, step):
    tag = unique(used, f"{point}{action}{step}".encode())
    p,b,call = scenario(root, stores[0][1], stores[1][1], loc, tag, action)
    client, remaining = target(p,step)
    def stop(send,frame):
        nonlocal remaining
        if frame[0] == b"BR.APPLYV":
            remaining -= 1
            if not remaining:
                raise Prepared(frame)
        return send(frame)
    with answer(client, stop):
        cmd = capture(call)
    pd, raw, fresh = stores[step!="data"]
    keys = raw("COMMAND","GETKEYS",*cmd)
    assert keys[0] == cmd[2] and len(keys)==int(cmd[1])
    ticket, = [r for r in client.pending() if r.id == cmd[-1]]
    assert ticket.key == cmd[2]
    if step=="data":
        assert keys[-1]==p.sites[0].key
        assert len(keys)=={"register":8,"add":8,"remove":8,"exit":8}[action]
    else:
        assert keys[0] == p.log.head
    before = raw("BR.MGETV",*keys)
    stage = f"{point}/{action}/{step}"
    print("P25 inject",stage,cmd[-1].decode(),flush=True)
    with diagnose(fresh,"P25",stage,(cmd[2],cmd[-1])):
        inject(pd,point,cmd,Expect(len(keys), True))

    def verify():
        with diagnose(fresh,"P25",stage,(cmd[2],cmd[-1])):
            committed = point not in BEFORE
            status = fresh("BR.RESULT",cmd[2],cmd[-1],"WITHSTATUS")
            rows = fresh("BR.MGETV",*keys)
            assert rows == raw("BR.MGETV",*keys)
            if committed:
                assert status == [b"COMMITTED",[1,[r[1] for r in rows]]]
                pos = 2
                for k,row,old in zip(keys,rows,before):
                    assert cmd[pos] == k and old[1] == cmd[pos+1]
                    if cmd[pos+2] == b"CHECK":
                        assert row == old
                        pos += 3
                    else:
                        assert cmd[pos+2] == b"SET" and row[0] == cmd[pos+3] and row[1] != old[1]
                        pos += 4
                assert pos == len(cmd)-2
            else:
                assert status == [b"MISSING",None] and before == rows
            if step != "data":
                assert p.log.result(ticket) == ("committed" if committed else "pending")
            d = inspect(p)
            # Killing the final control append cannot undo a business commit.
            applied = step == "settle" or (step == "data" and committed)
            if (step == "prepare" and not committed) or (step=="settle" and committed):
                assert d.outcome == "clear"
            elif applied:
                assert d.outcome == "committed"
                resolve(p,d)
            else:
                assert d.outcome == "pending" and operation(p,b,OID)["state"]=="blocked"
                p.freeze()
                p.rotate(p.preview()["plan"])
            result = operation(p,b,OID)
            if action == "register":
                assert result["state"] == ("ready" if applied else "unobserved")
            else:
                assert result["state"] == ("committed" if applied else
                                           "ready" if step=="prepare" and not committed else "fenced"), (stage,result)
            s = Dynamic(p)
            want = {"register":"absent","add":"active","remove":"draining","exit":"exited"}
            if not applied:
                want.update(add="joining",remove="active",exit="draining")
            assert s.status(b) == want[action]
            print("P25 verified",stage,cmd[-1].decode(),status[0],result["state"],flush=True)
    return verify


def run(actions=ACTIONS, points=("one_pc",)+BEFORE+AFTER):
    with TemporaryDirectory() as folder, ExitStack() as stack:
        root = Path(folder)
        stores = []
        for i in range(2):
            pd = stack.enter_context(tikv(fixed_layout=True))
            def node(cache):
                port = stack.enter_context(valkey(f"pd_endpoints={pd}", f"cache_entries={cache}"))
                return stack.enter_context(Raw(port))
            stores.append((pd,node(32),node(0)))
        loc = probe(Session(root/"probe",stores[1][1]), b"probe")
        used, delayed, until = set(), [], 0
        separated = False
        for point in points:
            if point!="one_pc" and not separated:
                for pd,_,_ in stores:
                    split(pd)
                separated = True
            for action, step in product(actions,STEPS):
                verify = prepare(root,stores,loc,used,point,action,step)
                if point in BEFORE:
                    delayed.append(verify)
                    until = time.monotonic()+21
                else:
                    verify()
        time.sleep(max(0,until-time.monotonic()))
        for verify in delayed:
            verify()
        if separated:
            for pd,_,_ in stores:
                assert_boundary(pd)
        total = len(actions)*len(STEPS)*len(points)
        assert len(used)==total*9
        print("P25", total, "managed commit boundaries passed")


if __name__ == "__main__":
    run()
