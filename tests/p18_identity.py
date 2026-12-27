"""Check pinned identities, same-name storage, stale CAS, corruption and no implicit reset."""
from contextlib import closing

from p16_business import fixture
from p17_relay import pair, Queue, fails
from bifrost_dataset import Stamp, Site, SQLiteSite, Isolated
from bifrost_sqlite import SQLiteInbox


def check(root, ports):
    src, dst = pair(root, ports)
    first = SQLiteSite(SQLiteInbox(root/"a", b"points"))
    other = SQLiteSite(SQLiteInbox(root/"b", b"points"))
    assert first.name == other.name
    for site in [Site(src), Site(dst), first, other]:
        base = site.read()
        assert site.empty() and base.stamp is None
        head = Stamp.fresh()
        assert site.replace(base, head)
        assert not site.empty() and not site.replace(base, Stamp.fresh())
        seen = site.read().require(head, base.location)
        assert not site.replace(base, head)
        later = head.advance()
        assert site.replace(seen, later)
        fails(Isolated, lambda: site.read().require(head, base.location))
        assert site.read().stamp == later and later.dataset == head.dataset
        assert later.revision == 1 and head.generation == later.generation == 1
        for i in range(56):
            raw = bytearray(later.encode())
            raw[i] ^= 1
            fails(Isolated, lambda: Stamp.parse(bytes(raw)))
    assert SQLiteSite(SQLiteInbox(root/"a", b"points")).read() == first.read()
    assert Site(Queue(src.client, src.name)).read() == Site(src).read()
    fails(Isolated, lambda: other.read().require(first.read().stamp, other.read().location))
    with closing(first.inbox._connect()) as db, db:
        db.execute("UPDATE relay_identity SET stamp=x'01'")
    fails(Isolated, first.read)
    print("Identity persists, competing initialization and stale CAS rejected, damaged bytes isolated")


if __name__ == "__main__":
    fixture(check)
