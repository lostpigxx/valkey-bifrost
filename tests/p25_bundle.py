"""All 128 mixtures of two generations of a seven-file recovery set."""
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from p24_restore import (queues, cluster, snapshot, publish, Dynamic, CREDIT, MAIL,
                         AUDIT, fails, Isolated)
from p25_operations import change
from bifrost_audit import check
from bifrost_bundle import seal, verify
from bifrost_control import pack
from bifrost_subscriptions import _identity


def save(folder, pd, controls):
    keys = [_identity(c)[4] for c in controls]
    report = folder.with_suffix(".report")
    inventory = check(controls[0],controls[1:])
    report.write_bytes(pack(inventory))
    image = snapshot(folder,pd,controls)
    files = dict(report=report,business=image.business,sqlite={keys[2]:image.sqlite},
                 controls={k:path for k,(path,_) in zip(keys,image.checkpoints,strict=True)})
    manifest = folder.with_suffix(".manifest")
    pin = seal(manifest,**files)
    assert verify(manifest,pin,**files)["format"]=="B25"
    return manifest,pin,files


def exercise(root):
    with cluster() as (pd,data):
        controls = p,a,b,c = queues(root/"sdk",data)
        s = Dynamic.enroll(p,[a,b])
        change(p,c,b"+","add")
        s = Dynamic(p)
        eid = publish(s,b"legacy")
        assert s.subscribe(a).deliver(eid,60000,**CREDIT)
        older = save(root/"old",pd,controls)
        for ctrl in controls:
            ctrl.rotate(ctrl.preview()["plan"])
        change(p,a,b"-","remove")
        s = Dynamic(p)
        assert s.subscribe(b).deliver(eid,60000,**MAIL)
        assert s.subscribe(c).deliver(eid,60000,**AUDIT)
        assert s.confirm(eid,[a,b,c],60000)
        change(p,a,b"x","exit")
        latest = save(root/"current",pd,controls)
        path,pin,current = latest
        fails(Isolated,lambda:verify(older[0],pin,**older[2]))
        steps = [("report",None),("business",None)] + [
            (group,key) for group in ("controls","sqlite") for key in current[group]]
        assert len(steps)==7
        passed = 0
        for choices in product(range(2),repeat=len(steps)):
            files = dict(controls={},sqlite={})
            for i,(kind,key) in zip(choices,steps):
                selected = (older,latest)[i][2][kind]
                if key:
                    files[kind][key] = selected[key]
                else:
                    files[kind] = selected
            if all(choices):
                verify(path,pin,**files)
                passed += 1
            else:
                fails(Isolated,lambda:verify(path,pin,**files))
        assert passed==1
        print("P25 128 backup mixtures, 127 rejected and only the latest accepted")


if __name__=="__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
