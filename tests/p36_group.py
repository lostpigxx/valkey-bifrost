"""A mixed B36 restore preserves draining obligations and SQLite receipts."""
from pathlib import Path
from tempfile import TemporaryDirectory

from p24_restore import AUDIT, checkpoint
from p35_rollback import (original, cluster, stage, key, Dynamic, change, publish, score, CREDIT, MAIL,
                          markers, fails, Isolated)
from p36_shards import run, stopped, BLOB
from bifrost_audit import check
from bifrost_bundle import seal, verify
from bifrost_checkpoint import Witness, dr
from bifrost_control import pack
from bifrost_durable import backup_sqlite, publish as immutable


def backup(root, pd, group):
    root.mkdir()
    controls = {}
    report, business, path = root/"report", root/"data.v10", root/"bundle"
    immutable(report, pack(check(group[0], group[1:])))
    for c in group:
        c.freeze()
        k = key(c)
        controls[k] = root/(k+".c19")
        checkpoint(c, controls[k])
    sqlite = root/"inbox.sqlite"
    backup_sqlite(group[2].sites[1].inbox.path, sqlite)
    run("export-shards", pd, business)
    run("verify", pd, business)
    files = dict(report=report, business=business, controls=controls, sqlite={key(group[2]): sqlite})
    pin = seal(path, **files)
    assert verify(path, pin, **files)["format"] == "B36"
    return path, pin, files


def exercise(root):
    with cluster() as (pd, data), cluster() as (_, authority):
        group = p, a, b, c = original(root/"start", data, authority)
        stream = Dynamic.enroll(p, [a, b])
        left = publish(stream, b"before")
        assert stream.subscribe(b).deliver(left, 60000, **MAIL)
        change(p, c, b"+", "add")
        change(p, a, b"-", "remove")
        stream = Dynamic(p)
        right = publish(stream, b"after")
        assert stream.subscribe(c).deliver(right, 60000, **AUDIT)
        for i in range(5):
            assert data("BR.SET", f"pad{i}", BLOB) == "OK"
        image = backup(root/"image", pd, group)
        path, pin, files = image
        w = Witness(root/"ledger")
        init = w.initialize(key(p))
        saved = w.publish(init["latest"], group, *image)["latest"]
        parts = sorted((root/"image/data.v10.parts").glob("*.bf10"))
        assert len(parts) >= 2
        before = [ctl.current() for ctl in group], markers(group)
        raw = parts[-1].read_bytes()
        parts[-1].write_bytes(raw[:-1])
        fails(Isolated, lambda: w.verify(saved, path, files))
        parts[-1].write_bytes(raw)
        assert before == ([ctl.current() for ctl in group], markers(group))
        with cluster(files["business"]) as (_, db), cluster() as (_, control):
            new = stage(root/"restored", db, control, image)
            fails(Isolated, lambda: dr.plan(group, new, path, pin, files))
            doc = w.plan(saved, group, new, path, files)
            args = group, new, path, files, doc["plan"], doc["approval"]
            claim = w.execute("claim", saved, *args)["latest"]
            proof = w.execute("fence", claim, *args)
            report = w.execute("activate", claim, *args, proof)["report"]
            assert [row["version"] for row in report["history"]] == [1, 3]
            p, a, b, c = new
            stream = Dynamic(p)
            assert stream.status(a) == "draining"
            assert not stream.subscribe(b).deliver(left, 60000, **MAIL)
            assert stream.subscribe(a).deliver(left, 60000, **CREDIT)
            assert stream.confirm(left, [a, b], 60000)
            assert stream.subscribe(b).deliver(right, 60000, **MAIL)
            assert stream.confirm(right, [b, c], 60000)
            assert stream.exit(a)
            assert [score(x) for x in (a,b,c)] == [b"10", b"50", b"40"]
            print("P36 B36", pin, "versions 1 3 original receipts, exit 10 50 40")
        damaged = root/"unpublished"
        with stopped("export_part", "export-shards", pd, damaged):
            part = Path(str(damaged)+".parts")/"0000.bf10"
            part.write_bytes(part.read_bytes()[:-1])
        run("resume-export", pd, damaged, reject="different staged part")
        assert not damaged.exists()


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
