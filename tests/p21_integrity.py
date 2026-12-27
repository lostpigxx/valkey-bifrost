"""A well-formed but replaced source completion must not produce a wrong credit."""
from dataclasses import replace

from p21_stream import routes, Stream, Raw, both, fails, Isolated
from p21_publish import publish, Event
from p21_independent import CREDIT, score
from bifrost_business import encode


def check(root, ports):
    p, a, b = routes(root, ports)
    stream = Stream.enroll(p, [a, b])
    eid = publish(stream, b"original")
    x = stream.subscribe(a)
    record = stream.queue.lookup(b"original")
    key = stream.queue._operation_key(record.operation_id)
    with Raw(ports[0]) as raw:
        changed = encode(replace(record, events=(Event(b"wrong", b"other"),)))
        assert raw("BR.SET", key, changed) == "OK"
        saved = a.current()
        fails(Isolated, lambda: x.deliver(eid, 60000, **CREDIT))
        assert a.current() == saved and score(a) is None
        assert raw("BR.SET", key, encode(record)) == "OK"
        h = x.claim(eid, 60000)
        assert raw("BR.SET", key, changed) == "OK"
        fails(Isolated, lambda: x.process(h, **CREDIT))
        assert score(a) is None
        assert raw("BR.SET", key, encode(record)) == "OK"
        assert x.process(h, **CREDIT) and score(a) == b"10"
    print("P21 replaced source record rejected before projection and before credit")


if __name__ == "__main__":
    both(check)
