"""Two persistent identities and a crash-resumable, independently authorized generation."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3

from p16_business import fixture
from p17_relay import pair, Queue, fails
from bifrost_control import Control, Isolated, InFlight
from bifrost_sqlite import SQLiteInbox

ROUTE = dict(source=b"store", consumer=b"credit")


def control(root, ports, external=False, tag=""):
    src, dst = pair(root, ports)
    if tag:
        src, dst = Queue(src.client, b"s"+tag.encode()), Queue(dst.client, b"t"+tag.encode())
    if external:
        dst = SQLiteInbox(root/("external"+tag), b"points")
    return Control(root/("witness"+tag), src, dst, **ROUTE)


def check(root, ports):
    for ext in (False, True):
        folder = root/str(ext)
        folder.mkdir()
        c = control(folder, ports, ext, str(ext))
        fails(sqlite3.OperationalError, c.check)
        c.provision()
        first, views = c.check()
        assert first["generation"] == 1 and views[0].stamp.dataset != views[1].stamp.dataset
        again = control(folder, ports, ext, str(ext))
        assert again.check() == (first, views)
        fails(Isolated, again.provision)
        c.freeze()
        fails(Isolated, again.check)
        p = again.preview()
        assert p == again.preview()
        fails(Isolated, lambda: again.rotate("wrong"))
        old = c.sites[1].replace
        c.sites[1].replace = lambda *a: (_ for _ in ()).throw(InterruptedError())
        fails(InterruptedError, lambda: c.rotate(p["plan"]))
        assert c.sites[0].read().stamp.generation == 2 and c.sites[1].read() == views[1]
        fails(Isolated, c.check)
        c.sites[1].replace = old

        def resume(_):
            try:
                return again.rotate(p["plan"])
            except (InFlight, Isolated):
                return None

        with ThreadPoolExecutor(6) as pool:
            assert 2 in list(pool.map(resume, range(12)))
        assert c.rotate(p["plan"]) == 2
        fails(Isolated, lambda: c.check(1))
        for site, view in zip(c.sites, views):
            assert not site.replace(view, view.stamp.advance())
            assert site.read().stamp.dataset == view.stamp.dataset
        assert c.check(2)[0]["generation"] == 2
        c.freeze()
        fails(Isolated, lambda: c.rotate(p["plan"]))
        assert c.rotate(c.preview()["plan"]) == 3
        with closing(sqlite3.connect(c.log.path)) as db, db:
            db.execute("DELETE FROM history WHERE n=1")
        fails(Isolated, lambda: control(folder, ports, ext, str(ext)))
        print("Generation, interruption, concurrent continuation and missing history passed", ext)


if __name__ == "__main__":
    fixture(check)
