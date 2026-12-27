"""Fixed multicast over independent protected flows. Never send on a recovery read."""
from hashlib import sha256
import json

import bifrost_business as business
from bifrost_control import marker, pack
from bifrost_dataset import Isolated, InFlight
from bifrost_evidence import Evidence
from bifrost_guard import BoundQueue, Relay
from bifrost_inbox import name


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
    key = queue._operation_key(expected.operation_id)
    raw, version = queue.client.read("BR.GETV", key)
    if raw != business.encode(expected):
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
