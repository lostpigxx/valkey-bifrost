"""Durable consumer identities and canonical, binary-safe Inbox records."""
from dataclasses import dataclass
import json
import zlib

import bifrost_business as business
from bifrost_business import Event, InvalidRecord, OperationConflict


def name(value):
    if not business.binary(value, 128):
        raise ValueError("empty identity")
    return value.hex().encode()


@dataclass(frozen=True)
class EventKey:
    source: bytes
    consumer: bytes
    event_id: bytes

    def __post_init__(self):
        name(self.source)
        name(self.consumer)
        if not business.binary(self.event_id, 600):
            raise ValueError("empty event ID")

    def prefix(self):
        return name(self.source)+b":"+name(self.consumer)+b":"

    def encode(self):
        return self.prefix()+self.event_id.hex().encode()


@dataclass(frozen=True)
class Intent:
    key: EventKey
    event: Event
    changes: tuple = ()
    result: bytes = b""

    def __post_init__(self):
        if type(self.key) is not EventKey or type(self.event) is not Event:
            raise TypeError("expected EventKey and Event")
        name(self.event.topic)
        business.binary(self.event.payload)
        business.binary(self.result)
        object.__setattr__(self, "changes", tuple(self.changes))
        if len(self.changes) > 10:
            raise ValueError("at most ten consumer actions")
        business.validate(self.changes)

    def encode(self):
        row = ["B17", self.key.source.hex(), self.key.consumer.hex(), self.key.event_id.hex(),
               self.event.topic.hex(), self.event.payload.hex(),
               [business._wire(v) for v in self.changes], self.result.hex()]
        body = json.dumps(row, separators=(",", ":")).encode("ascii")
        # Reserve space for the source-side target identity and attempt.
        return business.binary(body+zlib.crc32(body).to_bytes(4, "big"), 2**20-512)


def decode(raw, key=None):
    try:
        business.binary(raw)
        body, crc = raw[:-4], raw[-4:]
        if zlib.crc32(body).to_bytes(4, "big") != crc:
            raise ValueError("damaged inbox")
        _, source, consumer, eid, topic, payload, actions, result = json.loads(body)
        identity = EventKey(*map(bytes.fromhex, (source, consumer, eid)))
        record = Intent(identity, Event(bytes.fromhex(topic), bytes.fromhex(payload)),
                        tuple(map(business._change, actions)), bytes.fromhex(result))
        if record.encode() != raw or (key is not None and identity != key):
            raise ValueError("inconsistent inbox")
        return record
    except (ValueError, TypeError, RecursionError) as exc:
        raise InvalidRecord(key) from exc


def match(intent, stored):
    if stored is not None and stored != intent:
        raise OperationConflict(intent.key)
    return stored


class Retired(Exception):
    """This particular dispatch can no longer reach the target."""


def check_attempt(attempt):
    if not isinstance(attempt, bytes) or len(attempt) != 16:
        raise ValueError("expected a 16-byte attempt")
    return attempt


class Inbox:
    """One target transaction covers the receipt, dispatch fence and business keys."""

    def __init__(self, queue):
        self.queue = queue
        self.client = queue.client
        self.destination = b"bifrost:"+name(queue.name)
        self.prefix = queue.prefix+b"inbox:"

    def marker(self, key):
        return self.prefix+key.encode()

    def fence(self, key, attempt):
        return self.queue.prefix+b"retired:"+key.encode()+b":"+check_attempt(attempt).hex().encode()

    def lookup(self, key):
        raw, _ = self.client.read("BR.GETV", self.marker(key))
        return None if raw is None else decode(raw, key)

    def _snapshot(self, intent, attempt):
        key = intent.key
        marker, fence = self.marker(key), self.fence(key, attempt)
        (record, v), (stop, w) = self.client.read("BR.MGETV", marker, fence)
        found = None if record is None else match(intent, decode(record, key))
        if stop is not None:
            match(intent, decode(stop, key))
        return found, stop is not None, (marker, v), (fence, w)

    def consume(self, intent, attempt):
        data = intent.encode()
        found, retired, marker, fence = self._snapshot(intent, attempt)
        if found is not None:
            return found
        if retired:
            raise Retired(intent.key)
        try:
            terms = business.prepare(self.queue, intent.changes)
        except business.ConditionFailed:
            # A concurrent winner may itself have invalidated a precondition.
            saved = match(intent, self.lookup(intent.key))
            if saved is not None:
                return saved
            raise
        result = self.client.applyv((*marker, "SET", data), (*fence, "CHECK"), *terms,
                                    label=b"inbox:"+attempt)
        if result.applied:
            return intent
        found, retired, _, _ = self._snapshot(intent, attempt)
        if found is not None:
            return found
        if retired:
            raise Retired(intent.key)
        raise business.ConditionFailed(intent.key)

    def retired(self, intent, attempt):
        return self._snapshot(intent, attempt)[1]

    def retire(self, intent, attempt):
        """Fence the exact old attempt conditional on no matching receipt."""
        data = intent.encode()
        found, retired, marker, fence = self._snapshot(intent, attempt)
        if found is not None or retired:
            return found
        result = self.client.applyv((*fence, "SET", data), (*marker, "CHECK"),
                                    label=b"retire:"+attempt)
        if result.applied:
            return None
        found, retired, _, _ = self._snapshot(intent, attempt)
        if found is None and not retired:
            raise business.ConditionFailed(intent.key)
        return found

    def recover(self, intent, ticket):
        """Confirm this request separately from the permanent event result."""
        from bifrost import Unresolved

        if (ticket.key != self.marker(intent.key) or ticket.command != b"BR.APPLYV"
                or not ticket.label.startswith(b"inbox:") or len(ticket.label) != 22):
            raise ValueError("not the Inbox ticket for this event")
        reply = self.client.resolve(ticket.id, refresh=True)
        if reply.ticket != ticket:
            raise ValueError("wrong local journal")
        if not reply.applied:
            return None
        result = match(intent, self.lookup(intent.key))
        if result is None:
            raise Unresolved(ticket, "confirmed request missing its Inbox record")
        return result

    def events(self, source, consumer, prefix, page_size):
        group = EventKey(source, consumer, prefix).prefix()
        root = self.prefix+group
        # SLOTSCAN patterns are bounded to 1 KiB. Filter the longer suffix here.
        for marker in scan(self.client, root, page_size):
            if marker.startswith(root+prefix.hex().encode()):
                yield event_suffix(marker[len(root):], prefix)


def scan(client, prefix, page_size):
    cursor = b"0"
    while True:
        cursor, names = client.read("BR.SLOTSCAN", prefix, cursor, "MATCH", prefix+b"*",
                                    "COUNT", page_size)
        for k in names:
            if not k.startswith(prefix):
                raise InvalidRecord(k)
            yield k
        if cursor == b"0":
            return


def event_suffix(encoded, prefix):
    try:
        eid = bytes.fromhex(encoded.decode("ascii"))
        if not eid.startswith(prefix) or eid.hex().encode() != encoded:
            raise ValueError()
        return eid
    except (UnicodeError, ValueError) as exc:
        raise InvalidRecord(encoded) from exc
