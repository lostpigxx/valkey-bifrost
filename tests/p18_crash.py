"""Kill real processes at eight command boundaries, two local commits and four recovery steps."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import subprocess
import sys

from gate import crash
from module import valkey
from p18_admin import config, connect, cli
from p18_guard import publish, Relay, score, OPTIONS
from bifrost_recovery import inspect, resolve
from bifrost_evidence import Evidence
from stack import tikv, wait
from regions import split


def child(cfg, event, point):
    c = connect(cfg)
    w = Relay(c)

    def halt():
        cfg.with_suffix(".paused").touch()
        wait(lambda: False, timeout=60)

    if "-rotate" in point:
        site = c.sites[int(point[-1])]
        original = site.replace

        def replace(*args):
            if point.startswith("before"):
                halt()
            result = original(*args)
            halt()
            return result
        site.replace = replace
        c.freeze()
        c.rotate(c.preview()["plan"])
    elif "-sqlite" in point:
        if point.startswith("before"):
            local = w.inbox.inbox
            inside = local._inside

            def staged(*args):
                inside(*args)
                halt()
            local._inside = staged
        else:
            w.inbox.finish = lambda *a: halt()
        w.deliver(event, 1600, **OPTIONS)
    else:
        def hook(client):
            send = client._request

            def request(frame):
                if frame[0] != b"BR.APPLYV":
                    return send(frame)
                k = frame[2]
                if b":delivery:" in k:
                    op = "claim"
                elif b":inbox:" in k:
                    op = "consume"
                else:
                    assert b":relay:" in k
                    op = {b"S": "reserve", b"D": "ack"}[frame[5][:1]]
                if point == "before-"+op:
                    halt()
                value = send(frame)
                if point == "after-"+op:
                    halt()
                return value
            client._request = request

        for site in c.sites:
            hook(site.queue.client)
        w.deliver(event, 1600, **OPTIONS)
    raise AssertionError("missed crash point")


def run(root, ports):
    cases = ["claim", "reserve", "consume", "ack", "sqlite", "rotate0", "rotate1"]
    for i, point in enumerate(when+"-"+op for op in cases for when in ("before", "after")):
        folder = root/str(i)
        folder.mkdir()
        cfg = config(folder, ports, point.endswith("sqlite"))
        data = json.loads(cfg.read_bytes())
        for side in ("source", "target"):
            data[side]["name"] += bytes([i]).hex()
        cfg.write_text(json.dumps(data))
        c = connect(cfg, create=True)
        c.provision()
        w = Relay(c)
        eid = publish(w.queue)
        if "rotate" in point:
            assert w.deliver(eid, 60000, **OPTIONS)
        with subprocess.Popen([sys.executable, __file__, cfg, eid.hex(), point]) as proc:
            try:
                wait(cfg.with_suffix(".paused").exists, proc, timeout=35)
            finally:
                if proc.poll() is None:
                    crash(proc)
        c = connect(cfg)
        if "rotate" in point:
            state = cli(cfg, "status")
            assert state["mode"] == "changing"
            assert cli(cfg, "resume", state["plan"])["generation"] == 2
            assert cli(cfg, "resume", state["plan"])["generation"] == 2
        else:
            report = inspect(c)
            if point.startswith("before"):
                assert report.outcome == "pending"
                c.freeze()
                assert c.rotate(c.preview()["plan"]) == 2
            else:
                assert report.outcome == "committed"
                resolve(c, report)
            w = Relay(c)
            phase = w.audit(eid)
            assert phase == {
                "before-claim": "new", "after-claim": "new", "before-reserve": "new",
                "after-reserve": "pending", "before-consume": "pending", "after-consume": "confirmable",
                "before-sqlite": "pending", "after-sqlite": "confirmable", "before-ack": "confirmable",
                "after-ack": "delivered"}[point]
            if phase != "delivered":
                wait(lambda: w.box.state(eid).owner is None)
                h = w.box.claim(eid, 60000)
                if phase == "confirmable":
                    assert w.resume(h)
                else:
                    assert score(c) is None
                    if phase == "pending":
                        assert w.retire(h, w.attempt(eid).nonce) is None
                    assert w.process(h, **OPTIONS)
        assert score(c) == b"10" and Evidence(c).require_consistent() == {eid: "delivered"}
        print("P18 killed", point, "passed")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(Path(sys.argv[1]), bytes.fromhex(sys.argv[2]), sys.argv[3])
    else:
        with TemporaryDirectory(prefix="p18-crash-") as tmp, tikv() as pd:
            split(pd)
            with valkey(f"pd_endpoints={pd}") as a, valkey(f"pd_endpoints={pd}", "cache_entries=64") as b:
                run(Path(tmp), [a, b])
