"""Independent source and destination timelines. Offline audit never repairs data."""
from contextlib import contextmanager
from dataclasses import replace

from p14_client import Client
from bifrost_business import Check, ConditionFailed
from pathlib import Path
from tempfile import TemporaryDirectory

from module import valkey, Client as Raw
from p17_relay import (pair, publish, make, Worker, Inbox, OPTIONS, values, fails, LostLease,
                       OperationConflict, Queue)
from p17_cluster import Pause
from bifrost_relay import Diverged, InvalidState
from bifrost_sqlite import SQLiteInbox
from regions import split
from restore import ctl
from stack import tikv, wait


@contextmanager
def stores(folder, source=None, target=None):
    with tikv() as s, tikv() as t:
        left, right = split(s), split(t)
        if source is not None:
            ctl("import", s, source)
            ctl("import", t, target)
        with valkey(f"pd_endpoints={s}") as a, valkey(f"pd_endpoints={t}") as b:
            src, dst = pair(folder, [a, b])
            yield s, t, src, dst
        assert left() and right()


def drill(root):
    early, late = [(root/(v+"-src"), root/(v+"-dst")) for v in ("early", "late")]
    with stores(root) as (s, t, src, dst):
        w = make(src, dst)
        base = publish(src, b"base")
        first = w.deliver(base, 60000, **OPTIONS)
        a = publish(src, b"a")
        assert w.reconcile(page_size=1) == {base: "delivered", a: "new"}
        ctl("export", s, early[0])
        ctl("export", t, early[1])
        second = w.deliver(a, 60000, **OPTIONS)
        b = publish(src, b"b")
        third = w.deliver(b, 60000, **OPTIONS)
        c = publish(src, b"c")
        h = src.outbox.claim(c, 5000)
        p = Pause(src, Inbox(dst), source=b"store", consumer=b"credit")
        fails(InterruptedError, lambda: p.process(h, **OPTIONS))
        evidence = [first, second, third, w.lookup(c)]
        assert w.audit(c) == "confirmable" and values(dst, b"score") == [b"40"]
        ctl("export", s, late[0])
        ctl("export", t, late[1])
    cases = [(0, 1, ("untracked_target", "orphan_target", "orphan_target")),
             (1, 0, ("missing_target", "missing_target", "missing_target")),
             (0, 0, ("missing_target", "lost_both", "lost_both")),
             (1, 1, ("delivered", "delivered", "confirmable"))]
    for x, y, statuses in cases:
        left, right = (early, late)[x][0], (early, late)[y][1]
        with stores(root, left, right) as (s, t, src, dst):
            w = make(src, dst)
            expected = {base: "delivered", **dict(zip((a, b, c), statuses))}
            result = w.reconcile(evidence, page_size=1)
            assert result == expected, (result, expected)
            assert values(dst, b"score") == ([b"40"] if y else [b"10"])
            if x == y == 0:
                assert w.reconcile() == {base: "delivered", a: "new"}
            if x != y:
                fails(Diverged, lambda: w.lookup(b))
            ctl("verify", s, left)
            ctl("verify", t, right)
            if x == y == 1:
                fails(LostLease, lambda: w.resume(h))
                wait(lambda: src.outbox.state(c).owner is None)
                assert w.resume(src.outbox.claim(c, 60000)) == evidence[-1]
                assert values(dst, b"score") == [b"40"]
                with Raw(src.client.address[1]) as raw:
                    assert raw("BR.DEL", c) == 1
                fails(InvalidState, lambda: w.reconcile())
            print("Independent restore", x, y, statuses, "passed")


def external(root):
    with valkey("backend=memory") as port:
        src = Queue(Client(root/"audit", port=port), b"q"*128)
        inbox = SQLiteInbox(root/"external", b"db")
        w = Worker(src, inbox, source=b"s"*128, consumer=b"c"*128)
        eid = publish(src, b"x"*128)
        accepted = w.deliver(eid, 60000, **OPTIONS)
        assert w.reconcile([accepted], page_size=1) == {eid: "delivered"}
        fails(OperationConflict, lambda: w.reconcile([replace(accepted, result=b"no")]))
        other = Queue(src.client, b"other"*25)
        dest = Queue(src.client, b"target"*21)
        w = Worker(other, Inbox(dest), source=b"s"*128, consumer=b"c"*128)
        eid = publish(other, b"y"*128)
        assert w.deliver(eid, 60000, **OPTIONS)
        assert w.reconcile(page_size=1) == {eid: "delivered"}
        eid = publish(other, b"retired")
        d = other.outbox.claim(eid, 60000)
        actions = [Check(b"absent", b"value")]
        fails(ConditionFailed, lambda: w.process(d, changes=actions))
        attempt = w.attempt(eid)
        assert w.retire(d, attempt.nonce) is None and w.audit(eid) == "retired"
        with Raw(port) as raw:
            assert raw("BR.DEL", w.inbox.fence(attempt.intent.key, attempt.nonce)) == 1
        assert w.audit(eid) == "missing_fence"
        fails(Diverged, lambda: w.process(d, changes=actions))
        print("SQLite reconciliation, maximum identity sizes and mismatched checkpoint passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p17-audit-") as folder:
        external(Path(folder))
        drill(Path(folder))
