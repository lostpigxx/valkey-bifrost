"""Exercise the actual JSON CLI and repeat an interrupted source-only confirmation."""
import json
import subprocess
import sys

from module import ROOT
from p18_control import fixture
from p18_guard import publish, OPTIONS, Relay, score, fails
from p18_resolve import answer, lost, Unresolved
from bifrost_admin import connect
from stack import wait


def config(root, ports, ext=False):
    path = root/"config.json"
    dst = dict(sqlite="external") if ext else dict(journal="dst", port=ports[-1])
    path.write_text(json.dumps(dict(control="independent", origin=b"store".hex(), consumer=b"credit".hex(),
                                    source=dict(journal="src", name=b"orders".hex(), port=ports[0]),
                                    target=dict(**dst, name=b"points".hex()))))
    return path


def cli(cfg, *args, ok=True):
    p = subprocess.run([sys.executable, ROOT/"clients/python/bifrost_admin.py", cfg, *args],
                       text=True, capture_output=True, timeout=40)
    assert p.returncode == (0 if ok else 2), (args, p.stdout, p.stderr)
    return json.loads(p.stdout if ok else p.stderr)


def check(root, ports):
    cfg = config(root, ports)
    cli(cfg, "status", ok=False)
    assert list(root.iterdir()) == [cfg]
    cli(cfg, "enroll")
    c = connect(cfg)
    w = Relay(c)
    eid = publish(w.queue)
    delivery = w.box.claim(eid, 2000)
    with answer(c.sites[1].queue.client, lost):
        fails(Unresolved, lambda: w.process(delivery, **OPTIONS))
    status = cli(cfg, "status")["result"]
    assert status["outcome"] == "committed"
    cli(cfg, "resolve", "stale", ok=False)
    assert cli(cfg, "resolve", status["tip"])["result"] == "committed"
    assert cli(cfg, "audit")["events"] == {eid.hex(): "confirmable"}
    token = cli(cfg, "plan-ack", eid.hex())["approval"]
    cli(cfg, "ack", eid.hex(), "other", ok=False)
    wait(lambda: w.box.state(eid).owner is None)
    for _ in range(2):
        assert cli(cfg, "ack", eid.hex(), token)["status"] == "delivered"
    assert score(c) == b"10"
    proof = root/"saved"
    assert cli(cfg, "export", proof) == cli(cfg, "verify", proof)
    cli(cfg, "freeze")
    plan = cli(cfg, "plan")
    assert cli(cfg, "plan") == plan
    cli(cfg, "apply", "wrong", ok=False)
    for op in ("apply", "resume", "apply"):
        assert cli(cfg, op, plan["plan"])["generation"] == 2
    cli(cfg, "ack", eid.hex(), token, ok=False)
    cli(cfg, "verify", proof, ok=False)
    assert cli(cfg, "status")["result"]["outcome"] == "clear"
    assert score(c) == b"10"
    print("CLI offline inspection, explicit resolve, idempotent ACK and generation plan passed")


if __name__ == "__main__":
    fixture(check)
