"""A plan binds both identities and the current roster. Reopening cannot retarget it."""
import json
import subprocess
import sys

from module import ROOT
from p18_admin import config, connect, cli as admin
from p21_stream import both, Stream
from p21_publish import publish
from bifrost_dynamic import Dynamic


def cli(*args, ok=True):
    p = subprocess.run([sys.executable,ROOT/"clients/python/bifrost_members.py",*args],
                       capture_output=True,text=True,timeout=45)
    assert p.returncode==(0 if ok else 2),(args,p.stderr,p.stdout)
    return json.loads(p.stdout if ok else p.stderr)


def check(root,ports):
    def make(label):
        folder = root/label
        folder.mkdir()
        cfg = config(folder,ports)
        data = json.loads(cfg.read_bytes())
        data["consumer"] = label.encode().hex()
        for key in ("source","target"):
            data[key].update(name=(label+key).encode().hex(),protected=True)
        cfg.write_text(json.dumps(data))
        admin(cfg,"enroll")
        return cfg

    p,a,b,c = map(make,("producer","a","b","c"))
    assert cli(p,"enroll",a)["version"]==1
    d = Dynamic(connect(p))
    eid = publish(d,b"before")
    saved = cli(p,"roster",eid.hex())
    assert saved==cli(p,"roster") and cli(p,"status",b)["status"]=="absent"
    before = connect(p).current()
    add = cli(p,"plan","add",b)
    other = cli(p,"plan","add",c)
    assert cli(p,"apply","add",c,add["approval"],ok=False)["error"]=="Isolated"
    assert connect(p).current()==before
    assert cli(p,"apply","add",b,add["approval"])["version"]==2
    cli(p,"apply","add",c,other["approval"],ok=False)
    assert cli(p,"status",c)["status"]=="absent"
    remove = cli(p,"plan","remove",b)
    assert cli(p,"apply","remove",b,remove["approval"])["status"]=="draining"
    leave = cli(p,"plan","exit",b)
    assert cli(p,"apply","exit",b,leave["approval"])["status"]=="exited"
    assert cli(p,"roster")["version"]==3 and cli(p,"roster",eid.hex())==saved
    fixed = make("fixed")
    Stream.enroll(connect(fixed),[connect(c)])
    assert cli(fixed,"upgrade",c)["version"]==1
    print("P24 CLI old roster, wrong identity, stale plan, add, remove, exit and upgrade passed")


if __name__=="__main__":
    both(check)
