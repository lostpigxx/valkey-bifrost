"""Two real generations. No digest stored with a backup proves its freshness."""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from p24_restore import (cluster, routes, restored, MEMBERS, ProtectedQueue, attach,
                         probe, Session, Dynamic, publish, install, score, CREDIT, MAIL,
                         markers, fails, Isolated)
from p25_bundle import save
from p25_operations import change
from bifrost_bundle import verify
from bifrost_control import marker


def original(root, data, authority):
    root.mkdir()
    local = routes(root, [], consumers=MEMBERS, provision=False, peers=[data],
                   queue_type=ProtectedQueue)
    group = [attach(root, authority, c) for c in local]
    for c in group:
        c.provision()
    return group


def key(c):
    return marker(c.current()[0]["sides"][0]["stamp"]).dataset.hex()


def stage(root, data, authority, image):
    path, pin, files = image
    meta = verify(path, pin, **files)
    loc = probe(Session(root.parent/(root.name+"-pin"), authority), b"allocation")
    group = restored(root, data, authority, loc, next(iter(files["sqlite"].values())))
    for c, k in zip(group, files["controls"], strict=True):
        install(c, files["controls"][k], meta["controls"][k]["digest"])
        c.preview()
    return group


@contextmanager
def generations(root, publish_checkpoint=None):
    with cluster() as (pd, data), cluster() as (_, authority):
        group = p, a, b, c = original(root/"live", data, authority)
        stream = Dynamic.enroll(p, [a, b])
        change(p, c, b"expand", "add")
        stream = Dynamic(p)
        event = publish(stream, b"first")
        assert stream.subscribe(a).deliver(event, 60000, **CREDIT)
        assert stream.subscribe(b).deliver(event, 60000, **MAIL)
        early = save(root/"early", pd, group)
        if publish_checkpoint:
            publish_checkpoint(group, early)
        for ctl in group:
            ctl.rotate(ctl.preview()["plan"])
        stream = Dynamic(p)
        later = publish(stream, b"second")
        assert stream.subscribe(b).deliver(later, 60000, **MAIL)
        latest = save(root/"latest", pd, group)
        assert score(b) == b"50"
        assert early[1] != latest[1]
        yield group, early, latest


def baseline(root):
    with generations(root) as (group, early, latest):
        # Restore everything including the obsolete local copy of the pin.
        with cluster(early[2]["business"]) as (_, db), cluster() as (_, authority):
            stale = stage(root/"rollback", db, authority, early)
            assert [key(c) for c in stale] == [key(c) for c in group]
            assert [score(c) for c in (stale[2], group[2])] == [b"25", b"50"]
            assert [c.current()[0]["generation"] for c in (stale[0], group[0])] == [1, 2]
            fails(Isolated, lambda: verify(early[0], latest[1], **early[2]))
            print("P35.0 old B25 + co-restored pin, V9, four C19 and SQLite pass locally",
                  early[1], latest[1], "balances 25 50")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        baseline(Path(tmp))
