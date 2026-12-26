"""Real cross-key Inbox transaction with atomic business changes and retirement."""
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client as Raw
from p16_business import fixture, values
from p15_queue import Queue
from p14_client import Client, fails, ServerError
from bifrost_business import Adjust, Check, SetValue, ConditionFailed, MAX
from bifrost_inbox import EventKey, Event, Intent, InvalidRecord, OperationConflict, Inbox, Retired

KEY = EventKey(b"origin", b"points", b"evt\0\xff")
ATTEMPT = b"a"*16
INTENT = Intent(KEY, Event(b"paid", b"first"), [Adjust(b"score", 10), SetValue(b"last", b"ok", None)], b"ok")


def exclusion(boxes, base):
    with ThreadPoolExecutor(2) as pool:
        for i in range(32):
            key = replace(KEY, event_id=bytes([i]))
            intent = replace(INTENT, key=key, changes=[Adjust(b"visits", 1)])
            barrier = Barrier(2, timeout=15)

            def run(fn):
                barrier.wait()
                try:
                    return fn(intent, ATTEMPT)
                except Retired:
                    return None

            a, b = [pool.submit(run, fn) for fn in (boxes[0].consume, boxes[-1].retire)]
            assert a.result() == b.result() == boxes[0].lookup(key)
            if a.result() is None:
                fails(Retired, lambda: boxes[1].consume(intent, ATTEMPT))
                assert boxes[0].consume(intent, b"b"*16) == intent
            assert int(base()) == i+1


def check(folder, ports):
    queues = [Queue(Client(folder/str(i), port=ports[i % len(ports)]), b"points") for i in range(2)]
    q, peer = queues
    box, other = map(Inbox, queues)
    with Raw(ports[0]) as raw:
        score = q.business_key(b"score")
        assert raw("BR.SET", score, 0, "PX", 300000) == "OK"
        for term in (Check(b"x", b"absent"), Adjust(b"x", -1, 0), Adjust(b"x", MAX, maximum=1)):
            bad = replace(INTENT, changes=INTENT.changes+(term,))
            fails(ConditionFailed, lambda: box.consume(bad, ATTEMPT))
            assert other.lookup(KEY) is None and values(peer, b"score", b"last") == [b"0", None]
        assert raw("BR.HSET", q.business_key(b"x"), 1, 2) == 1
        wrong = replace(INTENT, changes=INTENT.changes+(Check(b"x", None),))
        fails(ServerError, lambda: box.consume(wrong, ATTEMPT))
        assert other.lookup(KEY) is None and values(peer, b"score", b"last") == [b"0", None]
        assert box.consume(INTENT, ATTEMPT) == other.lookup(KEY) == INTENT
        for i in range(100):
            assert other.consume(INTENT, i.to_bytes(16, "big")) == INTENT
        assert values(q, b"score", b"last") == [b"10", b"ok"] and 0 < raw("BR.PTTL", score) <= 300000
        assert other.retire(INTENT, ATTEMPT) == INTENT
        fails(OperationConflict, lambda: box.consume(replace(INTENT, result=b"no"), ATTEMPT))
        terms = [Adjust(b"counter"+bytes([i]), 1) for i in range(10)]
        full = replace(INTENT, key=replace(KEY, consumer=b"second"), changes=terms)
        assert box.consume(full, ATTEMPT) == full
        assert values(q, *(t.name for t in terms)) == [b"1"]*10
        fails(ValueError, lambda: replace(full, changes=terms+[Check(b"a", None)]))
        exclusion([box, other], lambda: values(peer, b"visits")[0])
        assert raw("BR.SET", box.marker(KEY), b"damaged") == "OK"
        fails(InvalidRecord, lambda: box.consume(INTENT, ATTEMPT))
        assert values(q, b"score") == [b"10"]
    print("100 duplicates, 12-key limit, TTL, final guards and 32 retirement races passed")


if __name__ == "__main__":
    fixture(check)
