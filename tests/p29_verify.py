"""Verify per-request evidence in completed local P25 and P29 regression logs."""
import ast
from collections import Counter
from itertools import product
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import re
import sys


def orders(log,phase,seeds,groups):
    rows = re.findall(r"^P"+phase+r" order (\d+) (\d+) ([0-3]) (\w+) ([a-f0-9]+) ([a-f0-9]+)$",log,re.M)
    expected = set(product(seeds,range(groups),range(4)))
    assert len(rows)==len(expected)==len(set(r[4] for r in rows))==len(set(r[5] for r in rows))
    assert {(int(a),int(b),int(c)) for a,b,c,*_ in rows}==expected
    blocks = {(int(a),int(b),d) for a,b,_,d,*_ in rows}
    assert blocks==set(product(seeds,range(groups),("project","claim","target","ack")))
    print("P"+phase, len(rows), "distinct orders and tickets",dict(Counter(r[3] for r in rows)))
    return rows


def check25(log):
    assert "P25 seed 2525 histories 8192 events 163840 linearizable" in log
    assert "P25 16 processes over separate business and control TiKV, sole winner" in log
    assert "P25 128 backup mixtures, 127 rejected" in log
    models = re.findall(r"^P25 model (\d+) 100000 (\{.+\})$",log,re.M)
    assert len(models)==4 and {int(s) for s,_ in models}==set(range(25001,25005))
    assert all(sum(ast.literal_eval(t).values())==100000 for _,t in models)
    seeds = range(25101,25106)
    rows = orders(log,"25",seeds,50)
    for seed in seeds:
        rng = Random(seed)
        for group in range(50):
            faults = ["project","claim","target","ack"]
            rng.shuffle(faults)
            jobs = [(f"{seed}-{group}-".encode()+rng.randbytes(12)).hex() for _ in range(4)]
            order = list(range(4))
            rng.shuffle(order)
            subset = [r for r in rows if r[:2]==(str(seed),str(group))]
            for i,(_,_,index,fault,event,ticket) in zip(order,subset,strict=True):
                assert i==int(index) and fault==faults[i]
                assert bytes.fromhex(event).endswith(f":event:{jobs[i]}:0".encode())
                assert re.fullmatch(rb"[0-9]+:[0-9a-f]{32}",bytes.fromhex(ticket))
                # Consume the draws for the two balances checked in the live test.
                rng.randint(1,999)
                if i in (1,2):
                    rng.randint(1,999)
    steps = ("prepare","ticket","data","settle")
    actions = ("register","add","remove","exit")
    gates = ("one_pc","locked","staged","prewritten","lost_ack","primary","partial")
    issued = re.findall(r"^P25 inject (\S+) (\S+)$",log,re.M)
    seen = re.findall(r"^P25 verified (\S+) (\S+) b'(\w+)' (\w+)$",log,re.M)
    assert len(issued)==len(seen)==len(set(t for _,t in issued))==112
    assert {s for s,_ in issued}=={"/".join(t) for t in product(gates,actions,steps)}
    assert sorted(issued)==sorted((s,t) for s,t,_,_ in seen)
    for label,_,status,state in seen:
        gate,action,step = label.split("/")
        committed = gate not in ("locked","staged","prewritten")
        assert status==("COMMITTED" if committed else "MISSING")
        applied = step=="settle" or (step=="data" and committed)
        if action=="register":
            assert state==("ready" if applied else "unobserved")
        elif applied:
            assert state=="committed"
        else:
            assert state==("ready" if step=="prepare" and not committed else "fenced")
    down = re.findall(r"^P25 outage (\S+) (\S+) (\w+)$",log,re.M)
    assert len(down)==len({r[1] for r in down})==32
    assert {r[0] for r in down}=={"-".join(t) for t in product(actions,steps,("True","False"))}
    for label,_,state in down:
        action,step,sent = label.split("-")
        applied = step=="settle" or (step=="data" and sent=="True")
        if action=="register":
            assert state==("unobserved" if not applied else "ready" if sent=="True" else "fenced")
        else:
            assert state==("committed" if applied else "fenced")
    assert not {t for _,t in issued}.intersection(t for _,t,_ in down)
    assert "P25 112 managed commit boundaries passed" in log
    print("P25 112 original gate IDs and 32 in-flight outage IDs verified")


def schedule(seed, group, rows):
    """Independently reconstruct the prescribed schedule from its seed and the observed IDs."""
    rng = Random(seed * 10000 + group)
    faults = ["project","claim","target","ack"]
    rng.shuffle(faults)
    start, stop = rng.choice(((1,2),(1,3),(2,3)))
    jobs = []
    for i in range(4):
        job = bytes.fromhex(f"{seed:08x}{group:08x}{i:02x}") + rng.randbytes(8)
        jobs.append((job.hex(),rng.randint(1,99),rng.randint(1,99)))
    order = list(range(4))
    rng.shuffle(order)
    transcript = []
    credit = notify = 0
    for i,(_,_,index,fault,event,ticket) in zip(order,rows,strict=True):
        job,amount,second = jobs[i]
        assert int(index)==i and faults[i]==fault
        assert bytes.fromhex(event).endswith(f":event:{job}:0".encode())
        assert re.fullmatch(rb"[0-9]+:[0-9a-f]{32}",bytes.fromhex(ticket))
        credit += amount
        if start<=i<stop:
            notify += second
        transcript.append([job,fault,credit,notify])
    return sha256(json.dumps(transcript,separators=(",",":")).encode()).digest()


def check29(log):
    assert "P29 retention, bundle, retirement and activation" in log
    assert "P29 16 real orders and 16 Valkey terminations" in log
    left,right = log.split("P29 16 real orders")
    seeds = range(29001,29005)
    for batch,n,label in ((left,1,"dual deployment"),(right,64,"in-memory")):
        rows = orders(batch,"29",seeds,n)
        for seed in seeds:
            rollup = sha256()
            for group in range(n):
                subset = [r for r in rows if r[:2]==(str(seed),str(group))]
                block = schedule(seed,group,subset)
                rollup.update(block)
                if group==0:
                    assert re.findall(fr"^P29 {label} {seed} (\S+)$",batch,re.M)==[block.hex()]
            if n==64:
                assert re.findall(fr"^P29 completed {seed} 256 (\S+)$",batch,re.M)==[rollup.hexdigest()]
    assert "P29 1024 orders with repeated archive and independent rebuild passed" in right
    assert "P29 four shared schedules have identical order, fault and balance digests" in log
    print("P29 all four matching digests verified")


def negative_controls(first, last):
    """Run against damaged in-memory copies. Keep the original evidence intact."""
    from contextlib import redirect_stdout
    from io import StringIO

    def reject(check, log, before, after):
        damaged = log.replace(before,after,1)
        assert damaged!=log
        with redirect_stdout(StringIO()):
            try:
                check(damaged)
            except AssertionError:
                return
        raise AssertionError("accepted a corrupted log")

    for verb in ("inject","verified","outage"):
        line = next(s for s in first.splitlines() if s.startswith("P25 "+verb+" "))
        reject(check25,first,line,"" if verb=="inject" else line.rsplit(" ",1)[0]+" wrong")
    for phase,check,log in (("25",check25,first),("29",check29,last)):
        a,b = [s for s in log.splitlines() if s.startswith("P"+phase+" order ")][:2]
        reject(check,log,a,a.rsplit(" ",1)[0]+" "+b.split()[-1])
        reject(check,log,a,a+"\n"+a)
        reject(check,log,a,a.replace(a.split()[-2],"00"))
    for label in ("in-memory","completed"):
        line = next(s for s in last.splitlines() if s.startswith("P29 "+label+" "))
        reject(check29,last,line,line.rsplit(" ",1)[0]+" 0")
    print("11 altered copies rejected")


if __name__=="__main__":
    if len(sys.argv)!=3 or not __debug__:
        raise SystemExit("python3 tests/p29_verify.py PATH_TO_P25_LOG PATH_TO_P29_LOG")
    first,last = [Path(arg).read_text() for arg in sys.argv[1:]]
    check25(first)
    check29(last)
    negative_controls(first,last)
