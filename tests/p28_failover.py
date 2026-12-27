"""Exclude mixed deployments, crash during group fencing and a target marker CAS."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from p24_restore import (cluster, queues, restored, probe, Session, Dynamic, publish, CREDIT, MAIL,
                         AUDIT, Isolated, fails, install, score, markers)
from p25_bundle import save
from p25_cli import cli
from p25_operations import change, operation
from bifrost_control import marker
from bifrost_failover import plan, fence, activate


def halt(*args,**kwargs):
    raise InterruptedError("interrupted handoff")


def scenario(root):
    with cluster() as (old_pd,data):
        old = p,a,b,c = queues(root/"old",data)
        s = Dynamic.enroll(p,[a,b])
        first = publish(s,b"past")
        assert s.subscribe(a).deliver(first,60000,**CREDIT)
        change(p,c,b"expand","add")
        s = Dynamic(p)
        second = publish(s,b"both")
        assert s.subscribe(b).deliver(second,60000,**MAIL)
        stale = s.queue
        path,pin,files = save(root/"image",old_pd,old)
        spec = root/"inventory.json"
        spec.write_text(json.dumps(dict(manifest="other.manifest", **files),default=str))
        assert cli("bifrost_dr.py",spec,"seal")["pin"] == pin
        assert cli("bifrost_dr.py",spec,"verify",pin)["format"]=="B25"
        cli("bifrost_dr.py",spec,"verify","bad",ok=False)
        previous = [r.preview()["plan"] for r in old]
        with cluster(files["business"]) as (_,db), cluster() as (_,authority):
            loc = probe(Session(root/"probe",authority),b"new")
            target = restored(root/"new",db,authority,loc,next(iter(files["sqlite"].values())))
            for route, prior in zip(target,old):
                key = marker(prior.current()[0]["sides"][0]["stamp"]).dataset.hex()
                from bifrost_bundle import verify
                expected = verify(path,pin,**files)["controls"][key]["digest"]
                install(route,files["controls"][key],expected)
            opening = markers(target)
            proposal = plan(old,target,path,pin,files)
            args = (old,target,path,files,proposal["plan"],proposal["approval"])
            fails(Isolated,lambda:plan(old,target[:-1],path,pin,files))
            fails(Isolated,lambda:fence(*args[:-1],"wrong"))
            assert all(r.current()[0]["mode"]=="frozen" for r in old)
            with patch.object(a.log,"edit",halt):
                fails(InterruptedError,lambda:fence(*args))
            assert p.current()[0]["mode"]=="retired28"
            assert a.current()[0]["mode"]=="frozen"
            fails(Isolated,lambda:activate(*args,{}))
            assert markers(target)==opening
            receipt = fence(*args)
            assert fence(*args)==receipt
            for route,earlier in zip(old,previous):
                fails(Isolated,lambda:route.rotate(earlier))
            fails(Isolated,lambda:stale.enqueue(b"late",b"bad"))
            fails(Isolated,lambda:activate(*args,dict(receipt,retired={})))
            assert markers(target)==opening
            # Stop after the second subscriber's source marker committed. No
            # partially resumed route may be mistaken for a second approval.
            ordered = sorted(target[1:], key=lambda c:marker(c.current()[0]["sides"][0]["stamp"]).dataset)
            site = ordered[1].sites[0]
            replace = site.replace
            def interrupt(*values):
                assert replace(*values)
                halt()
            with patch.object(site,"replace",interrupt):
                fails(InterruptedError,lambda:activate(*args,receipt))
            assert target[0].current()[0]["mode"]=="frozen"
            assert [c.current()[0]["mode"] for c in ordered]==["active","changing","frozen"]
            report = activate(*args,receipt)
            assert report==activate(*args,receipt)
            assert len(report["history"])==2
            p,a,b,c = target
            s = Dynamic(p)
            assert operation(p,c,b"expand")["effective_version"]==2
            for eid,peers in ((second,[a,b,c]),(first,[a,b])):
                for peer,options in zip(peers,[CREDIT,MAIL,AUDIT]):
                    s.subscribe(peer).deliver(eid,60000,**options)
                assert s.confirm(eid,peers,60000)
            assert [score(r) for r in (a,b,c)]==[b"20",b"50",b"40"]
            fails(Isolated,lambda:activate(*args,receipt))
            print("P28 two business clusters, independent target authority, partial fences, restart and balances passed")


if __name__=="__main__":
    with TemporaryDirectory() as folder:
        scenario(Path(folder))
