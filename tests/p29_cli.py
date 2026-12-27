"""Run the documented cold handoff commands with manifests and approvals on disk."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from p24_restore import cluster, ctl, Session, probe, install, Dynamic, publish, checkpoint
from p25_cli import setup, connect, cli
from bifrost_archive import connect as archived, apply, plan
from bifrost_subscriptions import _identity


def exercise(root):
    spec = root/"recovery.json"
    report = root/"report.json"
    with cluster() as (pd,db):
        old = [setup(root,[db.conn.getpeername()[1]],name) for name in ("orders","notify")]
        producer,subscriber = [connect(f) for f in old]
        s = Dynamic.enroll(producer,[subscriber])
        eid = publish(s,b"first")
        keys = [_identity(c)[4] for c in (producer,subscriber)]
        audit = cli("bifrost_ops.py",old[0],"check","--all",old[1])
        report.write_text(json.dumps(audit))
        checkpoints = {}
        pins = {}
        for key,c in zip(keys,[producer,subscriber]):
            c.freeze()
            checkpoints[key] = root/(key+".c19")
            pins[key] = checkpoint(c,checkpoints[key])
        directory = root/"segments"
        directory.mkdir()
        a = archived(old[0],directory)
        apply(a,plan(a,keep=1)["approval"],keep=1)
        def retain(*args):
            return cli("bifrost_retention.py",old[0],directory,checkpoints[keys[0]],pins[keys[0]],*args)
        for verb in ("hold","release","collect"):
            args = [verb] if verb=="collect" else [verb,"--name","saved"]
            proposal = retain(*args)
            result = retain(*args,"--approval",proposal["approval"])
            if verb=="hold":
                apply(a,plan(a)["approval"])
                assert not retain("collect")["remove"]
            if verb=="collect":
                assert len(result["removed"])==1
        business = root/"business.v9"
        ctl("export",pd,business)
        ctl("verify",pd,business)
        new = [root/"next"/str(i)/"config.json" for i in range(2)]
        data = dict(old=old,new=new,business=business,report=report,manifest="B25",
                    controls=checkpoints,sqlite={})
        spec.write_text(json.dumps(data,default=str))
        def dr(*args,ok=True):
            return cli("bifrost_dr.py",spec,*args,ok=ok)
        pin = dr("seal")["pin"]
        assert dr("verify",pin)["format"]=="B25"
        with cluster(business) as (_,target),cluster() as (_,control):
            loc = probe(Session(root/"probe",control),b"destination")
            for key,src,path in zip(keys,old,new):
                path.parent.mkdir(parents=True)
                cfg = json.loads(src.read_bytes())
                cfg["control"] = dict(backend="tikv",name=key,location=loc,
                                      journal="log",port=control.conn.getpeername()[1])
                for name in ("source","target"):
                    cfg[name]["port"] = target.conn.getpeername()[1]
                path.write_text(json.dumps(cfg))
                install(connect(path,attach=True),checkpoints[key],pins[key])
            move = dr("plan",pin)
            decision = root/"approved"
            decision.write_text(json.dumps(move))
            args = [pin,decision,"--approval",move["approval"]]
            proof = root/"receipt"
            proof.write_text("{}")
            assert dr("activate",*args,"--receipt",proof,ok=False)["error"]=="Isolated"
            ack = dr("fence",*args)
            proof.write_text(json.dumps(ack))
            after = dr("activate",*args,"--receipt",proof)
            assert after["history"]==audit["history"] and after["history"][0]["event"]==eid.hex()
            assert connect(old[0]).current()[0]["mode"]=="retired28"
            assert all(connect(f).check(2) for f in new)
    print("P29 retention, bundle, retirement and activation through independent CLI processes passed")


if __name__=="__main__":
    with TemporaryDirectory() as folder:
        exercise(Path(folder))
