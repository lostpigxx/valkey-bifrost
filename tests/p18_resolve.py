"""Lose the reply for a target commit, a condition rejection and an unsent request."""
from contextlib import contextmanager

from module import Client as Raw
from p18_guard import control, fixture, fails, publish, OPTIONS, score, Relay, intercept, Isolated
from bifrost import Unresolved
from bifrost_dataset import InFlight
from bifrost_recovery import inspect, resolve
from bifrost_evidence import Evidence


@contextmanager
def answer(client, transform):
    original = client._request
    client._request = lambda frame: transform(original, frame)
    try:
        yield
    finally:
        client._request = original


def lost(send, frame):
    result = send(frame)
    if frame[0] == b"BR.APPLYV":
        raise OSError("response lost")
    return result


def check(root, ports):
    c = control(root, ports)
    c.provision()
    w = Relay(c)
    eid = publish(w.queue)
    h = w.box.claim(eid, 60000)
    client = c.sites[1].queue.client
    with answer(client, lost):
        ticket = fails(Unresolved, lambda: w.process(h, **OPTIONS)).ticket
    assert c.current()[0]["sides"][1]["pending"]["request"] == ticket.id.hex()
    assert score(c) == b"10" and not c.sites[0].queue.outbox.state(eid).delivered
    saved = c.current()
    diagnosis = inspect(c)
    assert (diagnosis.outcome, diagnosis.receipt) == ("committed", "applied")
    assert client.pending() == [ticket] and c.current() == saved
    for val in ([b"COMMITTED", [1, []]], [b"COMMITTED", [0, []]], [b"MISSING"], None):
        with answer(client, lambda send, f: val if f[0] == b"BR.RESULT" else send(f)):
            if val == [b"COMMITTED", [0, []]]:
                assert inspect(c).outcome == "isolated"
            else:
                fails(Isolated, lambda: inspect(c))
    # Absence alone is inconclusive. The exact unique atomic successor is independent proof.
    with answer(client, lambda send, f: [b"MISSING", None] if f[0] == b"BR.RESULT" else send(f)):
        report = inspect(c)
        assert report.outcome == "committed" and report.receipt == "missing"
        resolve(c, report)
    fails(InFlight, lambda: resolve(c, diagnosis))
    assert w.audit(eid) == "confirmable" and w.resume(h).result == b"yes"
    assert client.resolve(ticket.id).applied and score(c) == b"10"
    assert Evidence(c).require_consistent() == {eid: "delivered"}

    # Prepare a stale first term. The marker CAS is still valid, the business CAS rejects.
    stale = w.queue.client.read("BR.GETV", w.queue.business_key(b"orders"))[1]
    other = publish(w.queue, b"b")
    with answer(c.sites[0].queue.client, lost):
        fails(Unresolved, lambda: w.queue.client.applyv(
            (w.queue.business_key(b"orders"), stale, "SET", b"100"), label=b"conflict"))
    report = inspect(c)
    assert report.outcome == report.receipt == "conflict"
    resolve(c, report)
    assert w.queue.client.read("BR.GETV", w.queue.business_key(b"orders"))[0] == b"2"

    d = w.box.claim(other, 60000)
    cmd = intercept(c.sites[1], lambda: w.process(d, **OPTIONS))
    report = inspect(c)
    assert report.outcome == "pending" and report.receipt == "missing"
    fails(Isolated, lambda: resolve(c, report))
    fails(InFlight, lambda: w.resume(d))
    assert score(c) == b"10"
    c.freeze()
    approved = c.preview()
    # The original, delayed send wins before the administrative fence.
    with Raw(ports[-1]) as raw:
        assert raw(*cmd)[0] == 1
    fails(Isolated, lambda: c.rotate(approved["plan"]))
    assert c.rotate(c.preview()["plan"]) == 2
    assert Relay(c).audit(other) == "confirmable" and score(c) == b"20"
    assert inspect(c).outcome == "clear"
    print("Lost success/conflict, false receipt, missing, delayed original and stale plan passed")


if __name__ == "__main__":
    fixture(check)
