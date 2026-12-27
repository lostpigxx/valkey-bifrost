"""An old grant receipt or a substituted control file must not unlock a worker."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import sqlite3

from module import valkey
from p18_control import Control, ROUTE, control, fails, Isolated
from p18_resolve import answer, lost, inspect, resolve, Unresolved
from p18_guard import Relay, publish, LostLease


def check(root, first, second):
    a, b = root/"a", root/"b"
    a.mkdir()
    b.mkdir()
    c = control(a, [first])
    site = c.sites[0]
    replace = site.replace

    def killed(*args):
        assert replace(*args)
        raise InterruptedError()

    site.replace = killed
    fails(InterruptedError, c.provision)
    c = control(a, [first])
    state = c.current()[0]
    assert state["mode"] == "enrolling"
    assert c.resume(state["plan"]) == 1
    w = Relay(c)
    eid = publish(w.queue)
    job = b"old"
    assert w.queue.enqueue(job, job)
    grants = []
    for call in (lambda: w.queue.claim(job, 120000), lambda: w.box.claim(eid, 120000)):
        with answer(c.sites[0].queue.client, lost):
            grants.append(fails(Unresolved, call).ticket)
        resolve(c, inspect(c))
    assert w.queue.recover_claim(job, grants[0]) and w.box.recover(eid, grants[1])
    c.freeze()
    c.rotate(c.preview()["plan"])
    fresh = Relay(c)
    fails(LostLease, lambda: fresh.queue.recover_claim(job, grants[0]))
    fails(LostLease, lambda: fresh.box.recover(eid, grants[1]))
    # A valid authority for different storage, same route and generation.
    other = control(b, [second])
    other.provision()
    other.freeze()
    other.rotate(other.preview()["plan"])
    with closing(sqlite3.connect(other.log.path)) as src, closing(sqlite3.connect(c.log.path)) as dst:
        src.backup(dst)
    fails(Isolated, c.current)
    fails(Isolated, lambda: fresh.queue.enqueue(b"unsafe", b"bad"))
    alias = root/"alias"
    os.link(other.log.path, alias)
    src, dst = other.sites
    src.queue.client.path = alias
    fails(ValueError, lambda: Control(other.log.path, src.queue, dst.queue, **ROUTE))
    print("Interrupted enrollment, old grant recovery, authority replacement and aliasing passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p18-authority-") as tmp, valkey("backend=memory") as a, \
            valkey("backend=memory") as b:
        check(Path(tmp), a, b)
