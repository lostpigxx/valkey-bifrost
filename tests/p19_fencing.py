"""Freeze before admission, after preparing, and after binding an actual business request."""
from p19_ledger import fixture, remote, worker, Relay, Isolated, fails, Client, Raw
from p18_guard import intercept
from p18_resolve import answer, Unresolved
from bifrost_recovery import inspect


def check(root, ports, business):
    for point in range(3):
        tag = bytes([point])
        c, other = [worker(root, [business], remote(root,p,tag), tag) for p in ports]
        c.provision()
        w = Relay(c)
        key = w.queue._keys(b"pending")[0]
        def admit():
            w.queue.enqueue(b"pending", b"old")
        pending = []
        def delay(send, frame):
            if frame[0] == b"BR.APPLYV":
                pending.append(frame)
                if len(pending) == point+1:
                    raise OSError("retained by transport")
            return send(frame)
        if point < 2:
            with answer(c.log.client, delay):
                ticket = fails(Unresolved, admit).ticket
            assert c.log.result(ticket) == "pending"
            frame = pending[-1]
            port = ports[0]
        else:
            frame = intercept(c.sites[0], admit)
            port = business
        assert inspect(other).outcome == ("clear" if point==0 else "pending")
        other.freeze()
        fails(Isolated, lambda: w.queue.enqueue(b"other", b"unsafe"))
        assert other.rotate(other.preview()["plan"]) == 2
        with Raw(port) as raw:
            assert raw(*frame) == [0,[]]
        if point < 2:
            assert c.log.result(ticket) == "conflict"
        assert inspect(c).outcome == "clear"
        assert Relay(c).queue.client.read("BR.GETV",key)[0] is None
        assert Relay(other).queue.enqueue(b"pending", b"new")
        assert Relay(c).queue.client.read("BR.GETV",key)[0] == b"new"
        print("Late frame fenced", ["prepare","ticket","business"][point])
    # The configured endpoint disappears. No fallback can dispatch a write.
    sender = c.sites[0].queue.client
    sent = []
    w = Relay(c)

    def offline(*args):
        raise ConnectionError()
    def spy(send, frame):
        if frame[0] == b"BR.APPLYV":
            sent.append(frame)
        return send(frame)
    with answer(c.log.client, offline), answer(sender, spy):
        fails(ConnectionError, lambda: w.queue.enqueue(b"down", b"value"))
    assert not sent
    print("No business admission on control outage")


if __name__ == "__main__":
    with fixture() as (folder,pd,peers,business):
        check(folder,peers,business)
