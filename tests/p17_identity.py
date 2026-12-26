"""Canonical identity includes the logical origin, consumer and full event ID."""
from dataclasses import replace
import zlib

from p14_client import fails
from bifrost_inbox import EventKey, Event, Intent, InvalidRecord, OperationConflict, match, decode
from bifrost_business import Adjust, SetValue, Check


def check():
    raw = b"\x00\xff:*:{}"
    keys = [EventKey(raw, b"a", raw), EventKey(raw, b"a:", raw), EventKey(raw+b":", b"a", raw),
            EventKey(raw, b"a", b":"+raw), EventKey(b"a", raw, raw)]
    assert len(set(k.encode() for k in keys)) == len(keys)
    changes = [Adjust(raw, -1, minimum=0), SetValue(b"a", raw, None), Check(b"x", None)]
    x = Intent(keys[0], Event(raw, raw), changes, raw)
    changes.clear()
    assert len(x.changes) == 3 and decode(x.encode(), x.key) == x
    for other in [replace(x, result=b""), replace(x, changes=x.changes[::-1]),
                  replace(x, event=Event(raw, b"x")), replace(x, event=Event(b"x", raw))]:
        fails(OperationConflict, lambda: match(x, other))
    for key in keys[1:]:
        fails(InvalidRecord, lambda: decode(x.encode(), key))
    for body in (x.encode()[:-5], b"{}", b" "+x.encode()[:-4], x.encode()[:-4].replace(b"B17", b"B16")):
        fails(InvalidRecord, lambda: decode(body+zlib.crc32(body).to_bytes(4, "big")))
    fails(InvalidRecord, lambda: decode(x.encode()[:-1]))
    fails(ValueError, lambda: EventKey(raw, b"", raw))
    fails(ValueError, lambda: EventKey(raw, raw, bytes(601)))
    fails(ValueError, lambda: replace(x, changes=x.changes*2))
    fails(ValueError, lambda: replace(x, result=bytes(524288)).encode())
    print("Binary identities, ordered intents, mismatches and damaged records passed")


if __name__ == "__main__":
    check()
