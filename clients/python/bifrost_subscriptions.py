"""Fixed multicast over independent protected flows. Never send on a recovery read."""
from hashlib import sha256
import json

import bifrost_business as business
from bifrost_control import marker, pack
from bifrost_dataset import Isolated, InFlight
from bifrost_evidence import Evidence
from bifrost_guard import BoundQueue, Relay
from bifrost_inbox import EventKey, Intent, name


_ROSTER = b"\0p21:roster"
_READY = b"\0p21:ready"


def _identity(control):
    """Dataset IDs survive approved handoffs. Neither location nor lease is an identity."""
    state, _ = control.check()
    return [*control.route, *(marker(s["stamp"]).dataset.hex() for s in state["sides"])]


def _manifest(producer, members):
    # A roster has deterministic order even if different callers enumerate peers differently.
    if not 1 <= len(members) <= 128:
        raise ValueError("expected 1..128 subscribers")
    people, datasets = set(), set()
    for route in [producer, *members]:
        if (len(route) != 6 or route[1] in people or route[4] == route[5]
                or datasets.intersection(route[4:])):
            raise ValueError("duplicate consumer or dataset")
        people.add(route[1])
        datasets.update(route[4:])
    return pack(["S21", producer, sorted(members, key=lambda row: row[1])])


def _record(op, body, events=()):
    return business.Completion(op, op, body, (), events)


def _check(queue, expected):
    """One immutable record checked in the same transaction as the dependent write."""
    # Check the permanent done marker. P18 uses the unique op: action
    # of each complete transaction to capture independent evidence.
    key = queue._keys(expected.job)[3]
    raw, version = queue.client.read("BR.GETV", key)
    if raw != expected.result:
        raise Isolated("membership changed")
    return key, version, "CHECK"


def _append(queue, record, *, binding=None):
    """Create a terminal record directly, without an intermediate work item.

    Reserved registration records and projections have no independent business actions.
    Their done marker, operation, event and all negative conditions commit together.
    """
    op = record.operation_id
    existing = queue.audit(op)
    if existing:
        if existing[0] != record:
            raise Isolated("conflicting membership or event")
        return
    state = queue.state(op)
    key = queue._operation_key(op)
    raw, version = queue.client.read("BR.GETV", key)
    if raw is not None or any(v is not None for v in (state.payload, state.result, state.dead)):
        raise InFlight("occupied publication identity")
    terms = queue._terms(op, state, {3: ("SET", record.result)})
    terms.append((key, version, "SET", business.encode(record)))
    if record.events:
        terms.extend(queue.outbox.stage(record))
    if binding:
        terms.append(_check(queue, binding))
    if not queue.client.applyv(*terms, label=b"complete:"+op).applied:
        raise InFlight("publication raced")


def _verify(relay, record):
    found = relay.queue.audit(record.operation_id)
    proof = Evidence(relay.control)
    if not found or found[0] != record or proof.completions.get(record.operation_id) != record:
        raise Isolated("membership evidence missing")


class _Publisher(BoundQueue):
    def __init__(self, flow, roster):
        super().__init__(flow.queue.client, flow.queue.name)
        self._roster = roster

    def enqueue(self, job, *args, **kwargs):
        if job in (_READY, _ROSTER):
            raise ValueError("reserved job")
        return super().enqueue(job, *args, **kwargs)

    def _finish_terms(self, lease, result, changes):
        return [*super()._finish_terms(lease, result, changes), _check(self, self._roster)]

    def ack(self, *args, **kwargs):
        raise Isolated("publish via complete")

    def complete(self, lease, *, operation_id, events, result=b"", changes=()):
        events, changes = tuple(events), tuple(changes)
        if (operation_id in (_READY, _ROSTER) or lease.job in (_READY, _ROSTER)
                or not events or len(changes)+2*len(events) > 4):
            raise ValueError("invalid publication or too many actions")
        # Leave room for the longest downstream identity and the 35-byte
        # summary. A publisher cannot know the consumers' optional changes.
        for i, event in enumerate(events):
            eid = self.outbox.event_id(operation_id, i)
            business.encode(_record(bytes(32), eid, (event,)))
            Intent(EventKey(bytes(128), bytes(128), bytes(600)), event, (), bytes(35)).encode()
        return super().complete(lease, operation_id=operation_id, events=events,
                                result=result, changes=changes)


class Stream:
    """A producer with a durable, immutable subscription list."""

    @classmethod
    def enroll(cls, producer, subscribers):
        """Run offline on newly provisioned flows. A matching partial enrollment can resume."""
        subscribers = tuple(subscribers)
        manifest = _manifest(_identity(producer), [_identity(c) for c in subscribers])
        roster = _record(_ROSTER, manifest)
        ready = _record(_READY, sha256(manifest).digest())
        producer_flow = Relay(producer)
        flows = [Relay(c) for c in subscribers]
        for flow in [producer_flow, *flows]:
            if flow.queue.lookup(_ROSTER):
                _verify(flow, roster)
            else:
                state, _ = flow.control.check(flow.generation)
                if any(marker(s["stamp"]).revision != state["generation"]-1 for s in state["sides"]):
                    raise Isolated("use fresh dedicated flows")
        # The producer records the exact plan before touching any subscriber.
        _append(producer_flow.queue, roster)
        for flow in flows:
            _append(flow.queue, roster)
            _verify(flow, roster)
        _append(producer_flow.queue, ready, binding=roster)
        return cls(producer)

    def __init__(self, producer):
        self._flow = Relay(producer)
        record = self._flow.queue.lookup(_ROSTER)
        if not record:
            raise Isolated("missing subscription plan")
        try:
            tag, route, members = json.loads(record.result)
            if (tag != "S21" or route != _identity(producer) or not isinstance(members, list)
                    or record.result != _manifest(route, members)):
                raise ValueError()
            self._members = {bytes.fromhex(m[1]): m for m in members}
        except (ValueError, TypeError, IndexError, RecursionError) as exc:
            raise Isolated("invalid subscription plan") from exc
        self._roster = _record(_ROSTER, record.result)
        self._digest = sha256(record.result).digest()
        self._ready = _record(_READY, self._digest)
        _verify(self._flow, self._roster)
        _verify(self._flow, self._ready)
        self.queue = _Publisher(self._flow, self._roster)

    @property
    def consumers(self):
        return tuple(self._members)

    def _open(self, control):
        name(control.consumer)
        if self._members.get(control.consumer) != _identity(control):
            raise Isolated("different subscription")
        flow = Relay(control)
        _verify(flow, self._roster)
        return flow

    def complete(self, *args, **kwargs):
        return self.queue.complete(*args, **kwargs)

    def _source(self, eid):
        _, op, index = self.queue.outbox._keys(eid)
        checked = self.queue.audit(op)
        if not checked or index >= len(checked[0].events):
            raise Isolated("unknown publication")
        return checked[0].events[index], checked[1][index]

    def pending(self, *, page_size=32):
        """Not yet confirmed in aggregate. This is a candidate scan only."""
        yield from self.queue.outbox.pending(page_size=page_size)
