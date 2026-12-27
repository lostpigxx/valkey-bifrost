"""Public management commands with separate files, terminals and process journals."""
import json
import subprocess
import sys

from module import ROOT
from p18_admin import config, connect, cli as admin
from p21_stream import both
from p25_operations import Dynamic


def setup(root,ports,label):
    folder = root/label
    folder.mkdir()
    path = config(folder,ports)
    data = json.loads(path.read_bytes())
    data["consumer"] = label.encode().hex()
    for key in ("source","target"):
        data[key].update(name=(label+key).encode().hex(),protected=True)
    path.write_text(json.dumps(data))
    admin(path,"enroll")
    return path


def cli(program,*args,ok=True):
    result = subprocess.run([sys.executable,ROOT/"clients/python"/program,*args],
                            capture_output=True,text=True,timeout=60)
    assert result.returncode == (0 if ok else 2), (args,result.stderr,result.stdout)
    return json.loads(result.stdout if ok else result.stderr)


def exercise(root,ports):
    p,a,b = [setup(root,ports,name) for name in ("producer","a","b")]
    Dynamic.enroll(connect(p),[connect(a)])
    def run(op,*args,ok=True):
        return cli("bifrost_ops.py",p,op,b,"00ff",*args,ok=ok)
    assert run("operation")["state"]=="unobserved"
    first = run("plan","add")
    assert run("register","add","--approval","wrong",ok=False)["error"]=="Isolated"
    ready = run("register","add","--approval",first["approval"])
    assert ready == run("recovery-plan")
    assert run("recover","--approval",first["approval"],ok=False)["error"]=="Isolated"
    result = run("recover","--approval",ready["approval"])
    assert result["state"]=="committed" and run("operation")==result
    assert cli("bifrost_ops.py",p,"check","--all",a,b)["version"]==2
    assert cli("bifrost_ops.py",p,"check","--all",a,ok=False)["error"]=="Isolated"
    print("P25 management CLI register, report, recover and exact inventory passed")


if __name__ == "__main__":
    both(exercise)
