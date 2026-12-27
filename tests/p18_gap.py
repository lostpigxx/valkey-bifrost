"""Negative controls. These use only unprotected P17 endpoints."""
from contextlib import closing
import sqlite3

from p16_business import fixture
from p17_relay import pair, publish, Worker, OPTIONS
from bifrost_sqlite import SQLiteInbox


def check(root, ports):
    src, _ = pair(root, ports)

    def connect(path):
        return Worker(src, SQLiteInbox(root/path, b"points"), source=b"store", consumer=b"credit")

    live, wrong = connect("live"), connect("wrong")
    with closing(sqlite3.connect(root/"live")) as before, closing(sqlite3.connect(root/"old")) as old:
        before.backup(old)
    a, b = publish(src, b"a"), publish(src, b"b")
    assert live.deliver(a, 30000, **OPTIONS)
    assert wrong.binding == live.binding
    assert wrong.inbox.lookup(live.key(a)) is None
    # A new event can be acknowledged on an unrelated database with the same name.
    assert wrong.deliver(b, 30000, **OPTIONS)
    restored = connect("old")
    assert restored.binding == live.binding == wrong.binding
    assert live.audit(b) == wrong.audit(a) == restored.audit(a) == "missing_target"
    assert [w.inbox.value(b"score") for w in (live, wrong, restored)] == [b"10", b"10", None]
    assert not list(src.outbox.pending())
    print("P17 negative control: identical route, split credits, stale backup reproduced")


if __name__ == "__main__":
    fixture(check)
