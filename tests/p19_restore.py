"""4x4x4 restore. The only trusted input is the separately retained latest C19 digest."""
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from p17_restore import stores,ctl
from p19_ledger import Authority, Control, ROUTE, remote, probe, Relay, publish, OPTIONS, score, fails, Isolated
from p16_model import Session
from bifrost_transfer import checkpoint, install
from bifrost_evidence import Evidence
from module import valkey, Client as Raw
from regions import split
from stack import tikv


def matrix(root):
    def image(name,i):
        return root/(name+str(i))
    pins = []
    events = []
    with tikv() as pd, stores(root) as (s,t,src,dst):
        split(pd)
        with valkey(f"pd_endpoints={pd}") as p:
            original = remote(root,p)
            c = Control(original,src,dst,**ROUTE)
            c.provision()
            for i in range(4):
                if i:
                    assert c.rotate(c.preview()["plan"]) == i+1
                    w = Relay(c)
                    eid = publish(w.queue,bytes([0xff,i]))
                    events.append(eid)
                    assert w.deliver(eid,60000,**OPTIONS)
                c.freeze()
                pins.append(checkpoint(c,image("c",i)))
                for cluster,name in [(s,"s"),(t,"t")]:
                    ctl("export",cluster,image(name,i))
            ctl("export",pd,root/"physical")
    assert len(set(pins)) == 4
    # Even an intact import of the authority on a fresh PD cannot authorize
    # a worker either via the old configured pin or via a re-probed location.
    with tikv() as pd:
        split(pd)
        ctl("import",pd,root/"physical")
        ctl("verify",pd,root/"physical")
        with valkey(f"pd_endpoints={pd}") as p:
            fails(Isolated,remote(root,p,location=original.location.hex()).snapshot)
            fails(Isolated,remote(root,p).snapshot)
    with tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
            client = Session(root/"receipts",peer)
            location = probe(client,b"check")
            outcomes = []
            for x,y in product(range(4),repeat=2):
                sfile,tfile = image("s",x),image("t",y)
                with stores(root,sfile,tfile) as (s,t,src,dst):
                    for z in range(4):
                        log = Authority(client,bytes([x,y,z]),location)
                        c = Control(log,src,dst,**ROUTE)
                        if z!=3:
                            fails(Isolated,lambda: install(c,image("c",z),pins[-1]))
                            assert not log.exists()
                            verdict = "old-control"
                        else:
                            install(c,image("c",z),pins[-1])
                            fails(Isolated,lambda: Relay(c))
                            before = c.current()
                            assert score(c) == [None,b"10",b"20",b"30"][y]
                            assert len(Evidence(c).audit()) == 3
                            ctl("verify",s,sfile)
                            ctl("verify",t,tfile)
                            if (x,y)!=(3,3):
                                fails(Isolated,c.preview)
                                assert before == c.current()
                                verdict = "old-business"
                            else:
                                assert c.rotate(c.preview()["plan"]) == 5
                                w = Relay(c)
                                assert Evidence(c).require_consistent() == dict.fromkeys(events,"delivered")
                                assert w.deliver(publish(w.queue,b"after"),60000,**OPTIONS)
                                assert score(c) == b"40"
                                verdict = "accepted"
                        outcomes.append(verdict)
                        print("Restore",x,y,z,verdict)
    assert [outcomes.count(k) for k in ("old-control","old-business","accepted")] == [48,15,1]
    print("64 three-way restores, 63 isolated, one activated")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p19-restore-") as tmp:
        matrix(Path(tmp))
