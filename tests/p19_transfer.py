"""SQLite to TiKV migration, interruption and independently pinned cold recovery."""
import json
import subprocess
import sys

from module import ROOT
from p18_admin import config, connect, cli as admin
from p19_ledger import fixture, remote, Relay, OPTIONS, publish, score, Isolated, fails
from p18_resolve import answer, Unresolved
from bifrost_transfer import checkpoint, install
from bifrost_evidence import Evidence


def cli(cfg,*args, ok=True):
    proc = subprocess.run([sys.executable,ROOT/"clients/python/bifrost_transfer.py",cfg,*args],
                          text=True,capture_output=True,timeout=60)
    assert proc.returncode == (0 if ok else 2), (proc.stdout,proc.stderr)
    return json.loads(proc.stdout if ok else proc.stderr)


def check(root, peers, p):
    path = config(root,[p])
    c = connect(path,create=True)
    c.provision()
    w = Relay(c)
    e = publish(w.queue)
    assert w.deliver(e,60000,**OPTIONS)
    image = root/"base"
    fails(Isolated, lambda: checkpoint(c,image))
    c.freeze()
    digest = cli(path,"checkpoint",image)["checkpoint"]
    fails(FileExistsError, lambda: checkpoint(c,image))
    config2 = root/"new.json"
    cfg = json.loads(path.read_bytes())
    cfg["control"] = dict(backend="tikv",port=peers[0],journal="control.db",name=b"route".hex(),
                          location=remote(root,peers[0]).location.hex())
    config2.write_text(json.dumps(cfg))
    target = connect(config2,create=True)
    bad = root/"damaged"
    for sample in [b"",image.read_bytes()[:-10],image.read_bytes()+b"\0"]:
        bad.write_bytes(sample)
        cli(config2,"install",bad,digest,ok=False)
    cli(config2,"install",image,"0"*64,ok=False)
    assert not target.log.exists()
    count = []
    def pause(send,frame):
        result = send(frame)
        if frame[0] == b"BR.APPLYV":
            count.append(frame)
            if len(count)==4:
                raise OSError("lost staging acknowledgement")
        return result
    with answer(target.log.client,pause):
        ticket = fails(Unresolved, lambda: install(target,image,digest)).ticket
    assert len(count)==4
    assert admin(config2,"control-result",ticket.id.decode()) == {"outcome":"committed"}
    assert target.log.client.pending()==[ticket]
    fails(Isolated, lambda: Relay(connect(config2)))
    first = cli(config2,"install",image,digest)
    assert first == cli(config2,"install",image,digest)
    assert admin(config2,"control-result",ticket.id.decode()) == {"outcome":"committed"}
    restored = connect(config2)
    assert restored.current()[0]["mode"] == "frozen"
    assert list(restored.log.history())[:-1] == list(c.log.history())
    assert restored.preview()["plan"] != c.preview()["plan"]
    assert restored.rotate(restored.preview()["plan"]) == 2
    cli(config2,"install",image,digest,ok=False)
    fails(Isolated,c.preview)
    fails(Isolated,lambda: w.lookup(e))
    assert Evidence(restored).require_consistent() == {e:"delivered"}
    assert score(restored) == b"10"
    restored.freeze()
    later = root/"later"
    trusted = checkpoint(restored,later)
    assert trusted != digest
    cfg["control"].update(name=b"new".hex(),port=peers[1])
    config2.write_text(json.dumps(cfg))
    cli(config2,"install",image,trusted,ok=False)
    cli(config2,"install",later,trusted)
    next_control = connect(config2)
    assert next_control.rotate(next_control.preview()["plan"]) == 3
    fails(Isolated, restored.preview)
    w = Relay(next_control)
    assert w.deliver(publish(w.queue,b"again"),60000,**OPTIONS)
    assert score(next_control) == b"20"
    print("Pinned checkpoint, interruption, SQLite migration and cold restore passed")


if __name__ == "__main__":
    with fixture() as (root,pd,peers,business):
        check(root,peers,business)
