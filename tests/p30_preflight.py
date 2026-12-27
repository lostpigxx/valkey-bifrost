"""Cold recovery of a damaged target with valid receipts and progress markers."""
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from p24_restore import (cluster, queues, restored, probe, Session, Dynamic, publish, CREDIT, MAIL,
                         Isolated, fails, install, score, markers)
from p25_bundle import save
from p25_operations import change
from bifrost_bundle import verify
from bifrost_control import marker
from bifrost_failover import plan, fence, activate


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


def exercise(old, new, path, pin, files):
    opening = markers(new)
    assert score(new[2]) == b"25"
    replace_balance(new[2], b"12")
    assert markers(new) == opening
    for c in new:
        c.preview()
    proposal = plan(old, new, path, pin, files)
    args = (old, new, path, files, proposal["plan"], proposal["approval"])
    receipt = fence(*args)
    assert all(c.current()[0]["mode"] == "retired28" for c in old)
    fails(Isolated, lambda: activate(*args, receipt))
    assert all(c.current()[0]["mode"] == "active" for c in new)
    print("P30.0 damage detected only AFTER retirement and activation")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, deployments(Path(tmp)) as args:
        exercise(*args)
