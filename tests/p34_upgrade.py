"""Offline upgrade against the actual P29 SDK from this repository's object database."""
from io import BytesIO
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from module import ROOT
from p24_restore import cluster, ctl, Session, probe, install, Dynamic, publish, score, CREDIT, markers
from p25_cli import setup, connect, cli
from bifrost_control import digest, pack
from bifrost_subscriptions import _identity

BASE = "bb2306d8d4f6d387f03317c396821ec82c93d0d1"


def prior(root):
    payload = subprocess.check_output(["git", "--no-lazy-fetch", "archive", "--format=zip",
                                       BASE, "clients/python"], cwd=ROOT)
    with ZipFile(BytesIO(payload)) as files:
        files.extractall(root)
    return root/"clients/python"


def replay(root, sdk, port):
    root.mkdir()
    prod, member, dest, large = [setup(root, [port], n) for n in ("prod", "member", "old", "new")]
    p, a = connect(prod), connect(member)
    stream = Dynamic.enroll(p, [a])
    orders = [publish(stream, bytes([i])) for i in range(3)]
    for eid in reversed(orders):
        assert stream.subscribe(a).deliver(eid, 60000, **CREDIT)
    tips = p.current(), a.current()
    tool = "bifrost_replay.py"
    def legacy(*args):
        return cli(sdk/tool, prod, dest, *args)
    proposal = legacy("plan", "--rebuild", member)
    assert proposal["manifest"][0] == "R26"
    legacy("create", "--rebuild", member, "--approval", proposal["approval"])
    progress = legacy("step", "--plan", legacy("status")["plan"])
    assert progress["next"] == orders[1].hex() and score(connect(dest)) == b"10"
    assert cli(tool, prod, dest, "status") == progress
    for expected in (20, 30):
        updated = cli(tool, prod, dest, "step", "--plan", progress["plan"])
        assert score(connect(dest)) == str(expected).encode()
    assert updated["next"] is None and legacy("status") == updated
    args = ["--rebuild", member, "--batch-size", "2"]
    proposal = cli(tool, prod, large, "plan", *args)
    current = cli(tool, prod, large, "create", *args, "--approval", proposal["approval"])
    assert current["batches"] == [2, 1]
    assert cli(sdk/tool, prod, large, "status", ok=False)["error"] == "Isolated"
    assert cli(tool, prod, large, "status") == current
    assert tips == (p.current(), a.current())
    print("P34 original R26 continued 10/20/30, legacy reader rejected R31")


def cold(root, sdk):
    with cluster() as (pd, db):
        old = [setup(root, [db.conn.getpeername()[1]], label) for label in ("orders", "notify")]
        p, a = controls = [connect(f) for f in old]
        stream = Dynamic.enroll(p, [a])
        first, second = [publish(stream, k) for k in (b"done", b"due")]
        assert stream.subscribe(a).deliver(first, 60000, **CREDIT)
        assert stream.confirm(first, [a], 60000)
        keys = [_identity(c)[4] for c in controls]
        report = root/"report"
        audit = cli(sdk/"bifrost_ops.py", old[0], "check", "--all", old[1])
        report.write_bytes(pack(audit))
        saves, pins = {}, {}
        for key, config in zip(keys, old):
            cli(sdk/"bifrost_admin.py", config, "freeze")
            saves[key] = root/(key+".c19")
            pins[key] = cli(sdk/"bifrost_transfer.py", config, "checkpoint", saves[key])["checkpoint"]
        business = root/"data.v9"
        ctl("export", pd, business)
        new = [root/"next"/key/"config.json" for key in keys]
        spec = root/"spec"
        spec.write_text(json.dumps(dict(old=old, new=new, manifest="B25", report=report,
                                        business=business, controls=saves, sqlite={}), default=str))
        dr = "bifrost_dr.py"
        pin = cli(sdk/dr, spec, "seal")["pin"]
        assert cli(dr, spec, "verify", pin)["format"] == "B25"
        with cluster(business) as (_, data), cluster() as (_, log):
            loc = probe(Session(root/"probe", log), b"p34")
            for key, src, dst in zip(keys, old, new):
                dst.parent.mkdir(parents=True)
                cfg = json.loads(src.read_bytes())
                cfg["control"] = dict(backend="tikv", name=key, location=loc, journal="ctl",
                                      port=log.conn.getpeername()[1])
                for side in ("source", "target"):
                    cfg[side]["port"] = data.conn.getpeername()[1]
                dst.write_bytes(pack(cfg))
                install(connect(dst, attach=True), saves[key], pins[key])
            group = controls+[connect(f) for f in new]
            before = markers(group), [c.current() for c in group]
            approved = root/"approval"
            for creator, reader, tag in ((sdk/dr, dr, "D28"), (dr, sdk/dr, "D30")):
                doc = cli(creator, spec, "plan", pin)
                assert doc["plan"]["format"] == tag
                approved.write_bytes(pack(doc))
                args = [spec, "fence", pin, approved, "--approval", doc["approval"]]
                assert cli(reader, *args, ok=False)["error"] == "Isolated"
            # Even a mathematically correct F28 is insufficient without live retirements.
            forged = {}
            for key, file in saves.items():
                image = json.loads(file.read_bytes())
                rows, tip = image["history"], image["tip"]
                final = dict(rows[-1], mode="retired28", event=["retired28", tip, doc["approval"]])
                forged[key] = digest(len(rows), bytes.fromhex(tip), pack(final)).hex()
            proof = root/"proof"
            proof.write_bytes(pack(dict(format="F28", approval=doc["approval"], retired=forged)))
            action = [spec, "activate", *args[2:], "--receipt", proof]
            failure = cli(dr, *action, ok=False)
            assert failure["error"] == "Isolated" and "acknowledgments" in failure["reason"]
            assert before == (markers(group), [c.current() for c in group])
            actual = cli(dr, *args)
            assert pack(actual) == proof.read_bytes()
            proof.write_bytes(pack(actual))
            result = cli(dr, *action)
            assert result["history"] == audit["history"]
            fresh, peer = group[2:]
            recovered = Dynamic(fresh)
            assert not recovered.subscribe(peer).deliver(first, 60000, **CREDIT)
            assert score(peer) == b"10"
            assert recovered.subscribe(peer).deliver(second, 60000, **CREDIT)
            assert recovered.confirm(second, [peer], 60000) and score(peer) == b"20"
            assert cli(dr, *action, ok=False)["error"] == "Isolated"
            print("P34 legacy B25/C19/V9 restored, authentic D28 rejected, live retirement required")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        sdk = prior(root)
        with cluster() as (_, db):
            replay(root/"replay", sdk, db.conn.getpeername()[1])
        cold(root, sdk)
