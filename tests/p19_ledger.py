"""Two independent frontends and one real, dedicated, cross-Region authority."""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import secrets

from module import valkey, Client as Raw
from p14_client import Client, fails
from p18_control import Control, ROUTE, Queue, SQLiteInbox
from p18_guard import Relay, OPTIONS, score, publish
from bifrost_authority import Authority, probe
from bifrost_dataset import Isolated, InFlight
from bifrost_evidence import Evidence
from regions import split, assert_boundary
from stack import tikv


def remote(root, port, stream=b"route", location=None):
    client = Client(root/"control.db", port=port)
    return Authority(client, stream, location or probe(client, stream))


def worker(root, ports, log, tag=b"", ext=None):
    src = Queue(Client(root/"src", port=ports[0]), b"src"+tag)
    dst = (SQLiteInbox(ext, b"dst"+tag) if ext else
           Queue(Client(root/"dst", port=ports[-1]), b"dst"+tag))
    return Control(log, src, dst, **ROUTE)


@contextmanager
def fixture():
    with TemporaryDirectory(prefix="p19-") as folder, tikv() as pd:
        split(pd)
        with valkey(f"pd_endpoints={pd}") as a, valkey(f"pd_endpoints={pd}", "cache_entries=32") as b, \
                valkey("backend=memory") as business:
            yield Path(folder), pd, [a,b], business
        assert_boundary(pd)


def check(root, ports, business):
    left, right = [remote(root, port, b"raw\0\xff") for port in ports]
    assert not left.exists()
    fails(Isolated, lambda: probe(Client(root/"memory", port=business), b"x"))
    wrong = Authority(left.client, b"x", (b"\x01"*16).hex())
    fails(Isolated, wrong.exists)
    left.create({"value": 0})
    fails(Isolated, lambda: right.create({}))
    initial = right.snapshot()
    with left.edit():
        pass
    assert left.snapshot() == initial
    with right.edit() as winner:
        winner["value"] = 1
    def race():
        with left.edit() as state:
            state["value"] = 2
            with right.edit() as newer:
                newer["value"] = 3
    fails(InFlight, race)
    assert list(left.history()) == [{"value": x} for x in [0, 1, 3]]
    large = secrets.token_bytes(1048576).hex()
    with right.edit() as state:
        state["value"] = large
    assert left.snapshot()[0]["value"] == large
    assert list(left.history()) == list(right.history())
    with Raw(ports[0]) as raw:
        key = left._key(3, 1)
        data = raw("BR.GET", key)
        assert raw("BR.SET", key, data[:-1]+bytes([data[-1]^1])) == "OK"
        fails(Isolated, right.snapshot)
        assert raw("BR.SET", key, data) == "OK"
        assert raw("BR.DEL", left._key(1)) == 1
        fails(Isolated, lambda: list(left.history()))
    print("Immutable ordinals, large binary evidence, corruption and competing edit passed")
    fails(Isolated, lambda: worker(root, ports, remote(root, ports[0])).provision())
    for ext in (None, root/"external"):
        tag = b"ext" if ext else b"kv"
        a,b = [worker(root,[business],remote(root, p, tag), tag, ext) for p in ports]
        a.provision()
        w = Relay(a)
        event = publish(w.queue)
        assert Relay(b).deliver(event, 60000, **OPTIONS) and score(a) == b"10"
        assert Evidence(a).require_consistent() == {event:"delivered"}
        b.freeze()
        assert a.rotate(b.preview()["plan"]) == 2
        assert b.check()[0] == a.check()[0]
        assert score(b) == b"10"
        fails(Isolated, lambda: w.lookup(event))
        print("Shared authority, cross-worker delivery, audit and generation passed", bool(ext))


if __name__ == "__main__":
    with fixture() as (folder, pd, peers, p):
        check(folder, peers, p)
