"""Loopback-only cuts, isolated Raft majorities, old owners and delayed requests."""
from contextlib import contextmanager, ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import socket

from gate import crash
from module import Client as Raw, valkey, encode
from p4_quorum import stopped, interrupt, leader
from p16_model import Session, ServerError
from p18_resolve import answer, Unresolved, inspect, resolve
from p23_system import flows, probe
from p24_restore import Dynamic, Isolated, CREDIT, MAIL, publish, score, fails
from bifrost_audit import check
from receipts import token
from regions import split
from replicas import business, cluster, replicated
from restore import ctl
from stack import HOST, wait


@contextmanager
def voters():
    with cluster() as (pd, api, nodes):
        wait(lambda: replicated(business(api), nodes), timeout=100)
        separated = split(pd, replicas=3)
        wait(lambda: separated() and len(business(api)) == 2
             and replicated(business(api), nodes), timeout=90)
        yield pd, api, nodes
        assert separated()
        wait(lambda: replicated(business(api), nodes), timeout=100)


def frontend(stack, pd, *options):
    port = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=64",
                                     "timeout_ms=3000", *options))
    peer = stack.enter_context(Raw(port))
    peer.conn.settimeout(12)
    return peer


class Link:
    """A one-frame loopback relay. Hold bytes off the upstream socket or drop a reply."""
    def __init__(self, upstream):
        self.upstream = upstream
        self.frame = None

    def sever(self, frame, *, forward):
        assert self.frame is None
        self.frame = frame
        with socket.socket() as listener:
            listener.bind((HOST, 0))
            listener.listen(1)
            listener.settimeout(5)
            # The writer sees EOF. The test owns both ends of this link.
            with socket.create_connection(listener.getsockname(), timeout=5) as client:
                with listener.accept()[0] as proxy:
                    proxy.settimeout(5)
                    payload = encode(*frame)
                    client.sendall(payload)
                    with proxy.makefile("rb") as reader:
                        self.data = reader.read(len(payload))
                    assert self.data == payload
                    if forward:
                        assert self.release()[0] == 1
                assert client.recv(1) == b""
        raise ConnectionResetError("loopback partition")

    def release(self):
        data, self.data = self.data, None
        assert data
        self.upstream.conn.sendall(data)
        return self.upstream.read()


def cut(client, link, call, *, sent):
    def relay(send, frame):
        if frame[0] == b"BR.APPLYV":
            return link.sever(frame, forward=sent)
        return send(frame)
    with answer(client, relay):
        ticket = fails(Unresolved, call).ticket
    assert ticket.id == link.frame[-1]
    return ticket


def counter_failure(stack, group, warm):
    pd, api, nodes = group
    key, rid = b"{demo}ledger", token(3600000)
    assert warm("BR.SET", key, 40) == "OK"
    assert warm("BR.GET", key) == warm("BR.GET", key) == b"40"
    cmd = ("BR.INCRBY", key, 2, "ID", rid)
    _, reply = interrupt(pd, api, nodes, warm, True, cmd, ("BR.GET", key), 42)
    assert reply.startswith("-UNKNOWN")
    fresh = frontend(stack, pd)
    receipt = fresh("BR.RESULT", key, rid, "WITHSTATUS")
    assert receipt in ([b"MISSING", None], [b"COMMITTED", 42]), receipt
    # Check both materialized data and slot revision independently. Never resend cmd.
    value = int(fresh("BR.GET", key))
    assert value in (40, 42) and (value == 42) == (receipt[0] == b"COMMITTED")
    assert warm("BR.GET", key) == str(value).encode()
    assert ctl(pd, 903) == f"slot=903 owner=1 epoch=1 revision={1+int(value == 42)}"
    print("P33 original", rid.hex(), "UNKNOWN", receipt[0].decode(), "observed", value)

    # The old gateway dies with a hot cache. Reopen that port under the old
    # configuration after moving the slot with only a surviving majority.
    old_port, proc = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=32",
                                                with_process=True))
    with Raw(old_port) as old:
        assert old("BR.GET", key) == str(value).encode()
    crash(proc)
    isolated = leader(api)
    with stopped([nodes[isolated]]):
        wait(lambda: all(r.get("leader", {}).get("store_id") in set(nodes)-{isolated}
                         for r in business(api)), timeout=90)
        assert "owner=2 epoch=2" in ctl(pd, 903, 1, 1, 2)
        current = frontend(stack, pd, "owner=2", "epoch=2")
        rid2 = token(3600000)
        assert current("BR.INCRBY", key, 7, "ID", rid2) == value+7
    wait(lambda: replicated(business(api), nodes), timeout=90)
    restarted = stack.enter_context(valkey(f"pd_endpoints={pd}", port=old_port))
    for stale in (warm, stack.enter_context(Raw(restarted))):
        for request in (("BR.GET", key), ("BR.INCRBY", key, 1), ("BR.RESULT", key, rid)):
            assert stale(*request).startswith("-FENCED")
    assert current("BR.RESULT", key, rid, "WITHSTATUS") == receipt
    assert current("BR.RESULT", key, rid2, "WITHSTATUS") == [b"COMMITTED", value+7]
    assert current("BR.GET", key) == str(value+7).encode()
    print("P33 new owner", rid2.hex(), "COMMITTED", value+7, "old voter and gateways fenced")


def exercise(root, stack, data, authority):
    db = [frontend(stack, data[0]) for _ in range(2)]
    logs = [frontend(stack, authority[0]) for _ in range(2)]
    loc = probe(Session(root/"probe", logs[0]), b"p33")
    p, a, b = flows(root, db, logs, loc, b"q33", create=True)
    stream = Dynamic.upgrade(p, [a, b])
    events = [publish(stream, b"part"+bytes([i])) for i in range(4)]
    x, y = stream.subscribe(a), stream.subscribe(b)

    # Credit A is already committed but its reply is cut. B's first source
    # projection has not yet reached Valkey. Preserve both original tickets.
    h = x.claim(events[0], 600000)
    sent = cut(a.sites[1].queue.client, Link(db[0]), lambda: x.process(h, **CREDIT), sent=True)
    delayed = Link(db[1])
    held = cut(b.sites[0].queue.client, delayed, lambda: y.claim(events[0], 600000), sent=False)
    assert score(a) == b"10" and score(b) is None
    peer = root/"other"
    peer.mkdir()
    other, left, right = flows(peer, db, logs, loc, b"q33", reverse=True,
                               sqlite=b.sites[1].inbox.path)
    assert inspect(left).outcome == "committed"
    pending = inspect(right)
    assert (pending.outcome, pending.receipt) == ("pending", "missing")
    fails(Isolated, lambda: resolve(right, pending))

    # A disconnected control endpoint is not permission to dispatch, even
    # when a different endpoint still observes a healthy control majority.
    old = stream.queue
    before = other.current()
    down = Link(logs[0])
    with answer(p.log.client, lambda _, frame: down.sever(frame, forward=False)):
        fails(ConnectionResetError, lambda: old.enqueue(b"cut", b"unsafe"))
    assert other.current() == before
    _, api, nodes = authority
    key = p.log.head
    expected = logs[0]("BR.GET", key)
    assert expected and logs[0]("BR.GET", key) == expected
    primary = leader(api)
    victim = next(i for i in nodes if i != primary)
    with stopped([nodes[primary], nodes[victim]]):
        for endpoint in logs:
            assert endpoint("BR.GET", key).startswith("-ERR storage")
        fails(ServerError, lambda: old.enqueue(b"quorum", b"unsafe"))
        fails(ServerError, lambda: inspect(left))
        assert score(a) == b"10" and score(b) is None
        print("P33 both control gateways unavailable, two unresolved deliveries retained")
        counter_failure(stack, data, db[0])
    wait(lambda: replicated(business(api), nodes) and logs[1]("BR.GET", key) == expected, timeout=120)
    assert other.current() == before
    for job in (b"cut", b"quorum"):
        assert p.sites[0].queue.state(job).payload is None

    # Recover the exact committed credit and fence the unknown one before
    # releasing those retained bytes once. No write is inferred from MISSING.
    d = inspect(left)
    assert (d.outcome, d.receipt) == ("committed", "applied")
    resolve(left, d)
    assert a.sites[1].queue.client.resolve(sent.id, refresh=True).applied
    assert x.resume(h) and score(a) == b"10"
    assert inspect(right) == pending
    right.freeze()
    assert right.rotate(right.preview()["plan"]) == 2
    assert delayed.release() == [0, []]
    assert not b.sites[0].queue.client.resolve(held.id, refresh=True).applied
    fails(Isolated, lambda: y.claim(events[0], 60000))
    print("P33 original", sent.id.hex(), "COMMITTED credit", held.id.hex(), "MISSING then conflict")
    current = Dynamic(other)
    for i, eid in enumerate(events):
        if i:
            assert current.subscribe(left).deliver(eid, 60000, **CREDIT)
        assert current.subscribe(right).deliver(eid, 60000, **MAIL)
        assert current.confirm(eid, [left, right], 60000)
        assert not current.subscribe(left).deliver(eid, 60000, **CREDIT)
        assert not current.subscribe(right).deliver(eid, 60000, **MAIL)
        assert [score(a), score(b)] == [str((i+1)*n).encode() for n in (10, 25)]
    report = check(p, [a, b])
    assert [r["event"] for r in report["history"]] == [eid.hex() for eid in events]
    assert all(r["status"] == "delivered" and list(r["members"].values()) == ["delivered"]*2
               for r in report["history"])
    assert report == check(other, [left, right])
    print("P33 four orders, eight credits, both independent control readers agree")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, voters() as data, voters() as logs, ExitStack() as stack:
        exercise(Path(tmp), stack, data, logs)
