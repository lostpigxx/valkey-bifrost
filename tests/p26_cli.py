"""Original member evidence, unrelated destinations, bad approvals, and delayed handles."""
import json
from p25_cli import setup, connect, cli, both, Dynamic
from p21_independent import CREDIT, publish, score, fails, Isolated
from bifrost_replay import Replay


def exercise(root,ports):
    p,a,b,c = [setup(root,ports,k) for k in ("origin","member","build","backfill")]
    producer,member = connect(p),connect(a)
    s = Dynamic.enroll(producer,[member])
    eid = publish(s)
    assert s.subscribe(member).deliver(eid,60000,**CREDIT)
    report = root/"selection"
    report.write_text(json.dumps([[eid.hex(),[["add","6e",7,0,100]],"00ff"]]))
    def run(dest,*args,ok=True):
        return cli("bifrost_replay.py",p,dest,*args,ok=ok)
    for dest,mode,config in ((b,"--rebuild",a),(c,"--selection",report)):
        plan = run(dest,"plan",mode,config)
        assert run(dest,"create",mode,config,"--approval","bad",ok=False)["error"]=="Isolated"
        result = run(dest,"create",mode,config,"--approval",plan["approval"])
        assert result["next"]==eid.hex()
        assert run(dest,"step","--plan","bad",ok=False)["error"]=="Isolated"
        current = connect(dest)
        stale = Replay(producer,current)
        current.freeze()
        current.rotate(current.preview()["plan"])
        fails(Isolated,stale.step)
        assert run(dest,"step","--plan",result["plan"])["next"] is None
        assert run(dest,"status")["events"]=={eid.hex():"delivered"}
    assert run(c,"status")["balances"]=={"6e":"37"} and score(connect(b))==b"10"
    assert s.audit(eid,[member])=="new" and score(member)==b"10"
    print("P26 CLI selection, rebuild, stale worker and distinct aggregate passed")


if __name__=="__main__":
    both(exercise)
