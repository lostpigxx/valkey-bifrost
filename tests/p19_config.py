"""Exercise the published CLI onboarding with two independent worker journals."""
from module import ROOT
from p18_admin import cli, connect
from p19_ledger import fixture, Relay, publish, OPTIONS, score, Isolated, fails
import json
import subprocess
import sys


def check(root,ports,biz):
    guide=(ROOT/"README.md").read_text().split("## 共享控制库与服务端写入隔离\n",1)[1]
    cfg=json.loads(guide.split("```json\n",1)[1].split("\n```",1)[0])
    for side in ("source","target"):
        cfg[side]["port"]=biz
    desc = cfg["control"]
    desc["port"]=ports[0]
    path = root/"flow.json"
    path.write_text(json.dumps(cfg))
    cli(path,"enroll",ok=False)
    cmd=[sys.executable,ROOT/"clients/python/bifrost_authority.py","127.0.0.1",str(ports[0]),desc["name"]]
    desc["location"]=subprocess.check_output(cmd,text=True,timeout=20).strip()
    path.write_text(json.dumps(cfg))
    cli(path,"enroll")
    p=connect(path)
    w=Relay(p)
    e=publish(w.queue)
    # The second machine starts without local SDK files. Its authority must
    # come from the configured cluster, not from copying the first journal.
    second = root/"other"
    second.mkdir()
    peer=second/"flow.json"
    desc["port"]=ports[1]
    peer.write_text(json.dumps(cfg))
    cli(peer,"attach")
    q=connect(peer)
    assert q.current()==p.current()
    assert Relay(q).deliver(e,60000,**OPTIONS) and score(p)==b"10"
    assert cli(path,"audit")["events"]=={e.hex():"delivered"}
    cli(peer,"freeze")
    fails(Isolated,lambda: w.lookup(e))
    assert cli(path,"apply",cli(peer,"plan")["plan"])["generation"]==2
    desc["name"]="ff"
    peer.write_text(json.dumps(cfg))
    cli(peer,"attach",ok=False)
    desc["backend"]="sqlite"
    peer.write_text(json.dumps(cfg))
    cli(peer,"status",ok=False)
    print("Protected P19 README, second worker attachment, no implicit creation or fallback passed")


if __name__=="__main__":
    with fixture() as (root,pd,peers,biz):
        check(root,peers,biz)
