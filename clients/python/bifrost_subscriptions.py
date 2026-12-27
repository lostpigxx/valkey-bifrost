"""Fixed multicast over independent protected flows. Never send on a recovery read."""
from dataclasses import dataclass
from hashlib import sha256
import json

import bifrost_business as business
from bifrost_control import marker, pack
from bifrost_dataset import Isolated, InFlight
from bifrost_evidence import Evidence
from bifrost_guard import BoundQueue, BoundDelivery, Relay
from bifrost_queue import LostLease, _duration
from bifrost_relay import Pending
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


def _append(queue, record, *, binding=None, extra=()):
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
    terms.extend(extra)
    if not queue.client.applyv(*terms, label=b"complete:"+op).applied:
        raise InFlight("publication raced")


def _verify(relay, record):
    found = relay.queue.audit(record.operation_id)
    proof = Evidence(relay.control)
    if not found or found[0] != record or proof.completions.get(record.operation_id) != record:
        raise Isolated("membership evidence missing")


def _require_fixed(control):
    # A missing head after corruption must never reactivate the old writer.
    key = b"\0p24:v:"+(1).to_bytes(8,"big")
    activated = Evidence(control).completions.get(key)
    if activated and not activated.events and activated.result.startswith(b"V24"):
        raise Isolated("membership already migrated")


class _Publisher(BoundQueue):
    _token = None

    def __init__(self, flow, roster):
        super().__init__(flow.queue.client, flow.queue.name)
        self.prefix = flow.queue.prefix
        self._roster = roster

    def enqueue(self, job, *args, **kwargs):
        if job in (_READY, _ROSTER):
            raise ValueError("reserved job")
        return super().enqueue(job, *args, **kwargs)

    def _transition(self, job, state, actions, label, *, grant=False):
        # Even an enqueue from a stale fixed publisher could occupy a future
        # version's reserved job ID. Check the head again in the transaction.
        key = self.prefix+b"head24"
        value, version = self.client.read("BR.GETV", key)
        if value != self._token:
            raise Isolated("publisher membership changed")
        if self._token is None:
            _require_fixed(self.client.control)
        terms = self._terms(job,state,actions)
        return self.client.applyv(*terms, (key,version,"CHECK"), label=label)

    def _finish_terms(self, lease, result, changes):
        terms = super()._finish_terms(lease, result, changes)
        key = self._keys(self._roster.job)[3]
        (raw, version), (active, _) = self.client.read("BR.MGETV", key, self.prefix+b"head24")
        if raw != self._roster.result or active is not None:
            raise Isolated("fixed roster no longer active")
        _require_fixed(self.client.control)
        return [*terms, (key, version, "CHECK")]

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
        if self._flow.queue.client.read("BR.GETV", self._flow.queue.prefix+b"head24")[0] is not None:
            raise Isolated("use the dynamic subscription reader")
        _require_fixed(producer)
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

    _membership = b""

    def _source(self, eid):
        _, op, index = self.queue.outbox._keys(eid)
        checked = self.queue.audit(op)
        if not checked or checked[0].membership != self._membership or index >= len(checked[0].events):
            raise Isolated("unknown publication")
        if Evidence(self._flow.control).completions.get(op) != checked[0]:
            raise Isolated("publication disagrees with independent evidence")
        return checked[0].events[index], checked[1][index]

    def pending(self, *, page_size=32):
        """Not yet confirmed in aggregate. This is a candidate scan only."""
        yield from self.queue.outbox.pending(page_size=page_size)

    def subscribe(self, control):
        return Subscription(self, self._open(control))

    def _proof(self, eid, controls):
        peers = {}
        for c in controls:
            if c.consumer in peers:
                raise Isolated("duplicate consumer")
            peers[c.consumer] = c
        if peers.keys() != self._members.keys():
            raise Isolated("the complete original roster is required")

        tips = [(c, c.current()[1]) for c in [self._flow.control, *peers.values()]]
        event, _ = self._source(eid)
        aggregate = Evidence(self._flow.control).require_consistent()[eid]
        results, receipts = {}, []
        for name in self.consumers:
            control = peers[name]
            sub = self.subscribe(control)
            _, key, status = sub._read(eid)
            facts = Evidence(control)
            inventory = facts.require_consistent()
            if inventory.get(key, "unstarted") != status:
                raise Isolated("progress disagrees with the independent history")
            results[name] = status
            if status == "delivered":
                intent = facts.accepted[key]
                if intent.event != event or intent != sub.lookup(eid):
                    raise Isolated("missing or different credit")
                receipts.append([name.hex(), sha256(intent.encode()).hexdigest()])

        summary = None
        if len(receipts) == len(self._members):
            body = pack([self._digest.hex(), eid.hex(), receipts])
            summary = b"C21"+sha256(body).digest()
        if aggregate != "new":
            attempt = self._flow.attempt(eid)
            if summary is None or not attempt or attempt.intent != Intent(
                    self._flow.key(eid), event, (), summary):
                raise Isolated("aggregate dispatch lacks matching subscriber confirmations")
        for c, tip in tips:
            c.check()
            if c.current()[1] != tip:
                raise InFlight("control changed during reconciliation")
        return results, aggregate, summary

    def report(self, eid, controls):
        """Read-only. Reconcile all subscriber evidence and the aggregate before returning."""
        return self._proof(eid, controls)[0]

    def audit(self, eid, controls):
        return self._proof(eid, controls)[1]

    def confirm(self, eid, controls, ms):
        """Publish a summary after all subscribers confirmed. Never replay a pending send."""
        _, aggregate, summary = self._proof(eid, controls)
        if aggregate == "delivered":
            return True
        if summary is None or aggregate == "pending":
            raise Pending(eid)
        return self._flow.deliver(eid, ms, result=summary) is not None

    def attempt(self, eid):
        return self._flow.attempt(eid)

    def retire(self, eid, controls, nonce, ms):
        """Fence an unconfirmed aggregate attempt before authorizing another one."""
        _, aggregate, summary = self._proof(eid, controls)
        if summary is None or aggregate != "pending" or self.attempt(eid).nonce != nonce:
            raise Isolated("wrong aggregate attempt")
        handle = self._flow.box.claim(eid, ms)
        if handle is None:
            raise InFlight("aggregate still leased")
        if self._flow.retire(handle, nonce) is None:
            self._flow.box.nack(handle)
            return False
        return True


@dataclass(frozen=True)
class Delivery:
    event_id: bytes
    consumer: bytes
    roster: bytes
    grant: BoundDelivery


class Subscription:
    """One protected source queue and Inbox per subscriber, addressed by producer event ID."""

    def __init__(self, stream, flow, *, registration=None):
        self.stream, self._flow = stream, flow
        self._registration = registration or stream._roster
        self.consumer = flow.consumer

    def _projection(self, eid):
        event, status = self.stream._source(eid)
        op = sha256(b"projection21:"+self.stream._digest+eid).digest()
        # Retain the complete original ID. A hash match alone cannot authorize reuse.
        record = _record(op, eid, (event,))
        return record, self._flow.box.event_id(op, 0), status

    def _read(self, eid):
        record, key, aggregate = self._projection(eid)
        saved = self._flow.queue.audit(record.operation_id)
        evidence = Evidence(self._flow.control).completions.get(record.operation_id)
        if evidence != (saved[0] if saved else None):
            raise Isolated("projection disagrees with independent evidence")
        status = self._flow.audit(key)
        if saved is None:
            if status != "absent":
                raise Isolated("missing subscription publication")
            status = "unstarted"
        elif saved[0] != record or status not in ("new", "pending", "confirmable", "retired", "delivered"):
            raise Isolated("inconsistent subscription")
        if aggregate == "delivered" and status != "delivered":
            raise Isolated("aggregate contradicts subscriber")
        return record, key, status

    def audit(self, eid):
        return self._read(eid)[2]

    def lookup(self, eid):
        return self._flow.lookup(self._read(eid)[1])

    def attempt(self, eid):
        return self._flow.attempt(self._read(eid)[1])

    def pending(self, *, page_size=32):
        for eid in self.stream.pending(page_size=page_size):
            if self.audit(eid) != "delivered":
                yield eid

    def _ensure(self, eid, ms, options=None):
        _duration(ms)
        record, key, status = self._read(eid)
        if options is not None:
            if len(options["changes"]) > 9:
                raise ValueError("at most nine business actions")
            Intent(self._flow.key(key), record.events[0], **options).encode()
        if status == "unstarted":
            _append(self._flow.queue, record, binding=self._registration)
        return key

    def _bind(self, eid, grant):
        if grant is not None:
            return Delivery(eid, self.consumer, self.stream._digest, grant)

    def _owned(self, handle):
        if (not isinstance(handle, Delivery) or handle.consumer != self.consumer
                or handle.roster != self.stream._digest
                or handle.grant.event_id != self._read(handle.event_id)[1]):
            raise LostLease("wrong publication or subscriber")
        return handle.grant

    def claim(self, eid, ms):
        return self._bind(eid, self._flow.box.claim(self._ensure(eid, ms), ms))

    def recover(self, eid, ticket):
        return self._bind(eid, self._flow.box.recover(self._read(eid)[1], ticket))

    def renew(self, handle, ms):
        return self._bind(handle.event_id, self._flow.box.renew(self._owned(handle), ms))

    def nack(self, handle):
        return self._flow.box.nack(self._owned(handle))

    def process(self, handle, *, changes=(), result=b""):
        return self._flow.process(self._owned(handle), changes=changes, result=result)

    def deliver(self, eid, ms, *, changes=(), result=b""):
        options = dict(changes=tuple(changes), result=result)
        return self._flow.deliver(self._ensure(eid, ms, options), ms, **options)

    def resume(self, handle):
        """Confirm a recorded attempt with a matching receipt. No target writes."""
        return self._flow.resume(self._owned(handle))

    def retire(self, handle, nonce):
        return self._flow.retire(self._owned(handle), nonce)
