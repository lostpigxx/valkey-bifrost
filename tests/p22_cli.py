"""Drive real maintenance commands and inspect the archive offline."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys

from module import ROOT, valkey
from p22_archive import provision, Relay, publish, score, OPTIONS
from p18_admin import cli as legacy

CLI = ROOT/"clients/python/bifrost_archive.py"


def cli(cfg, cold, *args, ok=True):
    proc = subprocess.run([sys.executable, CLI, cfg, cold, *map(str, args)],
                          text=True, capture_output=True, timeout=40)
    assert proc.returncode == (0 if ok else 2), (args, proc.stdout, proc.stderr)
    return json.loads(proc.stdout if ok else proc.stderr)


def check(folder, port):
    cfg, cold, _, c = provision(folder, [port], "cli", True)
    w = Relay(c)
    eid = publish(w.queue, b"hidden")
    assert w.deliver(eid, 60000, **OPTIONS)
    cli(cfg, cold, "plan-collect", 1, ok=False)
    assert cli(cfg, cold, "admin", "freeze") == {"mode": "frozen"}
    plan = cli(cfg, cold, "plan-collect", 2)
    assert plan == cli(cfg, cold, "plan-collect", 2)
    assert plan["start"] == 0 and plan["stop"] == plan["count"]-2
    cli(cfg, cold, "collect", 1, plan["approval"], ok=False)
    got = cli(cfg, cold, "collect", 2, plan["approval"])
    assert got == cli(cfg, cold, "verify") and got["retained"] == 2
    assert cli(cfg, cold, "at", 0) == dict(ordinal=0, generation=1, mode="enrolling", event="enroll")
    cli(cfg, cold, "at", got["count"], ok=False)
    legacy(cfg, "status", ok=False)
    assert cli(cfg, cold, "admin", "audit")["events"] == {eid.hex(): "delivered"}
    next_plan = cli(cfg, cold, "admin", "plan")["plan"]
    assert cli(cfg, cold, "admin", "apply", next_plan) == {"generation": 2}
    cli(cfg, cold, "plan-restore", ok=False)
    cli(cfg, cold, "admin", "freeze")
    plan = cli(cfg, cold, "plan-restore")
    cli(cfg, cold, "restore", "stale", ok=False)
    restored = cli(cfg, cold, "restore", plan["approval"])
    assert restored["tip"] == plan["tip"] and restored["archived"] == 0
    assert legacy(cfg, "status")["mode"] == "frozen" and score(c) == b"10"
    token = cli(cfg, cold, "plan-collect", 1)["approval"]
    return cfg, cold, cli(cfg, cold, "collect", 1, token)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p22-cli-") as tmp:
        with valkey("backend=memory") as p:
            path, archive, expected = check(Path(tmp), p)
        # No configured endpoints or journals remain accessible to the offline query.
        cfg = json.loads(path.read_bytes())
        path.write_text(json.dumps({"control": cfg["control"]}))
        files = [f for f in path.parent.iterdir() if f.is_file()]+list(archive.iterdir())
        contents = {f: f.read_bytes() for f in files}
        assert cli(path, archive, "verify") == expected
        assert cli(path, archive, "at", 0)["event"] == "enroll"
        assert cli(path, archive, "at", expected["count"]-1)["mode"] == "frozen"
        backup = path.parent/"mirror"
        backup.mkdir()
        cli(path, archive, "mirror", archive, ok=False)
        for _ in range(2):
            assert cli(path, archive, "mirror", backup) == expected
            assert cli(path, backup, "verify") == expected
        assert all(p.read_bytes() == data for p, data in contents.items())
        # Restoration deliberately retained the older archive. Damage only
        # the current catalog entry, identified by the newly created mirror.
        [mirrored] = backup.glob("*.bf22")
        segment = archive/mirrored.name
        segment.write_bytes(b"damaged")
        cli(path, archive, "verify", ok=False)
        assert cli(path, backup, "verify") == expected
        cli(path, backup, "mirror", archive, ok=False)
        assert segment.read_bytes() == b"damaged"
        path.write_text(json.dumps({"control": "missing"}))
        cli(path, archive, "verify", ok=False)
        assert not (path.parent/"missing").exists()
        path.write_text(json.dumps({"control": {"backend": "tikv"}}))
        for op in ("verify", "plan-restore"):
            cli(path, archive, op, ok=False)
        print("P22 CLI maintenance, P18 administration, query with stopped servers and no fallback passed")
