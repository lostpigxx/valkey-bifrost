"""Cold recovery of a damaged target with valid receipts and progress markers."""
from contextlib import closing, contextmanager
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from p24_restore import (cluster, queues, restored, probe, Session, Dynamic, publish, CREDIT, MAIL,
                         Isolated, fails, install, score, markers)
from p25_bundle import save
from p25_operations import change
from bifrost_bundle import verify, seal
from bifrost_control import marker, pack
from bifrost_failover import plan, fence, activate, status, _sequence


@contextmanager
def deployments(root):
    with cluster() as (pd, data):
        old = p, a, b, c = queues(root/"old", data)
        stream = Dynamic.enroll(p, [a, b])
        first = publish(stream, b"past")
        assert stream.subscribe(a).deliver(first, 60000, **CREDIT)
        assert stream.subscribe(b).deliver(first, 60000, **MAIL)
        assert stream.confirm(first, [a, b], 60000)
        change(p, c, b"expand", "add")
        second = publish(Dynamic(p), b"open")
        assert Dynamic(p).subscribe(a).deliver(second, 60000, **CREDIT)
        path, pin, files = save(root/"image", pd, old)
        meta = verify(path, pin, **files)
        with cluster(files["business"]) as (_, db), cluster() as (_, authority):
            loc = probe(Session(root/"probe", authority), b"new")
            new = restored(root/"new", db, authority, loc, next(iter(files["sqlite"].values())))
            for route, prior in zip(new, old, strict=True):
                key = marker(prior.current()[0]["sides"][0]["stamp"]).dataset.hex()
                install(route, files["controls"][key], meta["controls"][key]["digest"])
            yield old, new, path, pin, files


def replace_balance(route, value):
    inbox = route.sites[1].inbox
    with closing(inbox._connect()) as sql, sql:
        assert sql.execute("UPDATE relay_data SET value=? WHERE ns=?", (value, inbox.namespace)).rowcount == 1
    assert score(route) == value


def contradict(old, new, path, files):
    # Valid file digests and freeze tips alone do not prove semantic agreement.
    for field in ("members", "history", "head"):
        data = json.loads(files["report"].read_bytes())
        del data["digest"]
        if field == "members":
            next(iter(data["members"].values()))["status"] = "exited"
        elif field == "history":
            data["history"][-1]["status"] = "delivered"
        else:
            data["head"] = "00" * 40
        altered = path.with_suffix("."+field)
        report = altered.with_suffix("."+field+".report")
        report.write_bytes(pack(dict(data, digest=sha256(pack(data)).hexdigest())))
        subset = dict(files, report=report)
        pin = seal(altered, **subset)
        error = fails(Isolated, lambda: plan(old, new, altered, pin, subset))
        assert field in str(error)


def exercise(old, new, path, pin, files):
    opening = markers(new)
    assert score(new[2]) == b"25"
    replace_balance(new[2], b"12")
    assert markers(new) == opening
    for c in new:
        c.preview()
    before = [c.current() for c in old + new]
    fails(Isolated, lambda: plan(old, new, path, pin, files))
    replace_balance(new[2], b"25")
    contradict(old, new, path, files)
    proposal = plan(old, new, path, pin, files)
    doc, approval = proposal["plan"], proposal["approval"]
    args = (old, new, path, files, doc, approval)
    assert doc["audit"]["unfinished"] == 1 and doc["audit"]["events"] == 2
    assert set(status(*args)["original"].values()) == {"frozen"}
    fails(Isolated, lambda: fence(*args[:4], dict(doc, format="D28"), approval))
    fails(Isolated, lambda: fence(*args[:4], dict(doc, audit={}), approval))
    for route in (old[2], new[2]):
        replace_balance(route, b"11")
        fails(Isolated, lambda: fence(*args))
        assert score(route) == b"11"
        replace_balance(route, b"25")
    # A foreign, otherwise unreferenced fence does not change the visible balance.
    inbox = new[2].sites[1].inbox
    row = (inbox.namespace, b"foreign", bytes(16), b"other")
    with closing(inbox._connect()) as db:
        with db:
            db.execute("INSERT INTO relay_retired VALUES(?,?,?,?)", row)
        assert "business data differs" in str(fails(Isolated, lambda: fence(*args)))
        with db:
            assert db.execute("DELETE FROM relay_retired WHERE ns=? AND k=?", row[:2]).rowcount == 1
    assert [c.current() for c in old + new] == before and markers(new) == opening
    receipt = fence(*args)
    replace_balance(new[2], b"99")
    fails(Isolated, lambda: activate(*args, receipt))
    assert markers(new) == opening
    replace_balance(new[2], b"25")
    report = activate(*args, receipt)
    assert [r["status"] for r in report["history"]] == ["delivered", "new"]
    print("P30 damaged source/target before plan, retirement and activation rejected")


if __name__ == "__main__":
    for retired, statuses in (({"a"}, ["frozen"]*3), ({"p"}, ["active","frozen","frozen"]),
                              ({"p","a","b"}, ["changing","active","frozen"]),
                              ({"p","a","b"}, ["active","frozen","active"])):
        fails(Isolated, lambda: _sequence("p", "abp", retired, dict(zip("abp", statuses))))
    with TemporaryDirectory() as tmp, deployments(Path(tmp)) as args:
        exercise(*args)
