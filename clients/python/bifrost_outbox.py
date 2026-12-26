"""Transactional outbox. A delivery may repeat. Its binary event ID never changes."""
from dataclasses import dataclass
import secrets

import bifrost_business as business
from bifrost_queue import InvalidState, LostLease, _duration, _id


@dataclass(frozen=True)
class Delivery:
    event_id: bytes
    event: business.Event
    owner: bytes
    version: bytes


@dataclass(frozen=True)
class DeliveryState:
    event: business.Event
    delivered: bool
    owner: bytes | None
    versions: tuple[bytes, ...]


class Outbox:
    """One logical delivery stream per queue. ACK state is permanent."""

    def __init__(self, queue):
        self.queue = queue
        self.client = queue.client
        self.prefix = queue.prefix + b"event:"

    def event_id(self, operation_id, index):
        if type(index) is not int or not 0 <= index < 3:
            raise ValueError("invalid event index")
        return self.prefix + _id(operation_id) + b":" + str(index).encode()

    def _keys(self, event_id):
        if not isinstance(event_id, bytes) or not event_id.startswith(self.prefix):
            raise ValueError("foreign event ID")
        suffix = event_id[len(self.prefix):]
        op, index = suffix.split(b":")
        operation_id = bytes.fromhex(op.decode("ascii"))
        index = int(index)
        if self.event_id(operation_id, index) != event_id:
            raise ValueError("noncanonical event ID")
        return (self.queue.prefix+b"delivery:"+suffix, event_id,
                self.queue._operation_key(operation_id)), operation_id, index

    def stage(self, outcome):
        pairs = []
        for i in range(len(outcome.events)):
            keys, _, _ = self._keys(self.event_id(outcome.operation_id, i))
            pairs.extend(keys[:2])
        if not pairs:
            return []
        rows = self.client.read("BR.MGETV", *pairs)
        terms = []
        for i, (key, (current, token)) in enumerate(zip(pairs, rows, strict=True)):
            if current is not None:
                # A competing complete may already have published this event.
                raise business.ConditionFailed(key)
            op = ("SET", b"pending") if i % 2 else ("CHECK",)
            terms.append((key, token, *op))
        return terms

    def state(self, event_id):
        keys, operation_id, index = self._keys(event_id)
        rows = self.client.read("BR.MGETV", *keys)
        (owner, _), (status, _), (raw, _) = rows
        if raw is None and status is None and owner is None:
            return None
        if raw is None or status not in (b"pending", b"delivered"):
            raise InvalidState(event_id)
        completion = business.decode(operation_id, raw)
        if index >= len(completion.events) or (owner is not None and
                (len(owner) != 16 or status == b"delivered")):
            raise InvalidState(event_id)
        return DeliveryState(completion.events[index], status == b"delivered", owner,
                             tuple(row[1] for row in rows))

    def pending(self, *, page_size=32):
        cursor = b"0"
        while True:
            cursor, names = self.client.read("BR.SLOTSCAN", self.prefix, cursor, "MATCH",
                                             self.prefix+b"*", "COUNT", page_size, "TYPE", "string")
            for name in names:
                state = self.state(name)
                if state is not None and not state.delivered:
                    yield name
            if cursor == b"0":
                return

    def _grant(self, event_id, state, ms):
        owner = secrets.token_bytes(16)
        keys, _, _ = self._keys(event_id)
        a, b, c = state.versions
        reply = self.client.applyv((keys[0], a, "PX", _duration(ms), owner),
                                   (keys[1], b, "CHECK"), (keys[2], c, "CHECK"),
                                   label=b"delivery:"+owner)
        if not reply.applied:
            return None
        return self._handle(event_id, owner, reply.versions[0])

    def claim(self, event_id, ms):
        state = self.state(event_id)
        if state is None or state.delivered or state.owner is not None:
            return None
        return self._grant(event_id, state, ms)

    def _handle(self, event_id, owner, version):
        state = self.state(event_id)
        if state is None or state.owner != owner or state.versions[0] != version:
            raise LostLease(event_id)
        return Delivery(event_id, state.event, owner, version)

    def recover(self, event_id, ticket):
        keys, _, _ = self._keys(event_id)
        result = self.client.resolve(ticket.id)
        prefix = b"delivery:"
        if (result.ticket != ticket or ticket.key != keys[0] or ticket.command != b"BR.APPLYV"
                or not ticket.label.startswith(prefix) or len(ticket.label) != len(prefix)+16):
            raise ValueError("ticket does not identify this delivery")
        if not result.applied:
            return None
        return self._handle(event_id, ticket.label[len(prefix):], result.versions[0])

    def _owned(self, delivery):
        state = self.state(delivery.event_id)
        if (state is None or state.delivered or state.owner is None or state.owner != delivery.owner
                or delivery.version != state.versions[0] or delivery.event != state.event):
            raise LostLease(delivery.event_id)
        return state

    def renew(self, delivery, ms):
        new = self._grant(delivery.event_id, self._owned(delivery), ms)
        if new is None:
            raise LostLease(delivery.event_id)
        return new

    def _finish(self, delivery, delivered, changes):
        state = self._owned(delivery)
        keys, _, _ = self._keys(delivery.event_id)
        a, b, c = state.versions
        action = ("SET", b"delivered") if delivered else ("CHECK",)
        terms = [(keys[0], a, "DEL"), (keys[1], b, *action), (keys[2], c, "CHECK")]
        terms.extend(business.prepare(self.queue, changes))
        result = self.client.applyv(*terms, label=b"delivered" if delivered else b"release")
        if not result.applied:
            self._owned(delivery)
            raise business.ConditionFailed(delivery.event_id)
        return result

    def nack(self, delivery):
        return self._finish(delivery, False, ())

    def ack(self, delivery, *, changes=()):
        changes = tuple(changes)
        if len(changes) > 9:
            raise ValueError("at most nine consumer actions")
        return self._finish(delivery, True, changes)
