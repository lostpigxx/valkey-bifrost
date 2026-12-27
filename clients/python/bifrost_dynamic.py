"""Versioned delivery obligations. No write or receipt replay in any reader."""
from dataclasses import replace
from hashlib import sha256

from bifrost_business import Completion, OperationConflict
from bifrost_control import marker, pack
from bifrost_dataset import InFlight, Isolated
from bifrost_evidence import Evidence
from bifrost_guard import BoundQueue, Relay
from bifrost_relay import Pending
from bifrost_subscriptions import (
    _Publisher, _append, _identity, _manifest, _record, _verify, _READY, _ROSTER,
    Stream, Subscription,
)
from bifrost_versions import Timeline, RESERVED, _op


def _head(queue):
    return queue.prefix+b"head24"


def _expect(queue, token):
    raw, version = queue.client.read("BR.GETV", _head(queue))
    if raw != token:
        raise Isolated("open the current membership version")
    return version


def _install(flow, record, previous, token, bootstrap=None):
    q = flow.queue
    head = _head(q)
    extra = [(head, _expect(q, previous), "SET", token)]
    if bootstrap is not None:
        # Refresh the old CHECK key's V1 in the activation transaction. An
        # already assembled P21 publication must lose even if it binds later.
        key = q._keys(_ROSTER)[3]
        value, version = q.client.read("BR.GETV", key)
        if value != bootstrap.result:
            raise Isolated("inconsistent bootstrap")
        extra.append((key, version, "SET", value))
    _append(q, record, extra=extra)


class _VersionedPublisher(_Publisher):
    def __init__(self, flow, token):
        super().__init__(flow, None)
        self._token = token

    def enqueue(self, job, *args, **kwargs):
        if job.startswith(RESERVED):
            raise ValueError("reserved membership job")
        return super().enqueue(job, *args, **kwargs)

    def _finish_terms(self, lease, result, changes):
        terms = BoundQueue._finish_terms(self, lease, result, changes)
        return [*terms, (_head(self), _expect(self, self._token), "CHECK")]

    def _completion(self, operation_id, job, result, changes, events):
        if operation_id.startswith(RESERVED) or job.startswith(RESERVED):
            raise ValueError("reserved membership identity")
        requested = Completion(operation_id, job, result, changes, events, self._token)
        # An identical completed business request always refers to its original
        # publication, even if the caller opened a newer membership meanwhile.
        existing = self.lookup(operation_id)
        if existing is not None:
            if replace(existing, membership=self._token) != requested:
                raise OperationConflict(operation_id)
            if Evidence(self.client.control).completions.get(operation_id) != existing:
                raise Isolated("unverified publication")
            return existing
        return requested


def _replay(flow):
    """Validate the producer's durable commit order against physical versions."""
    facts = Evidence(flow.control)
    q = flow.queue
    chain = Timeline(_identity(flow.control))
    events = {}
    ready = False
    roster = facts.completions.get(_ROSTER)
    for op, record in facts.completions.items():
        if op in (_ROSTER, _READY) or op.startswith(RESERVED):
            saved = q.audit(op)
            if not saved or saved[0] != record:
                raise Isolated("missing or changed membership record")
            if op == _READY:
                if not roster or record != _record(_READY, sha256(roster.result).digest()):
                    raise Isolated("incorrect fixed roster receipt")
                ready = True
            elif op != _ROSTER:
                if not ready:
                    raise Isolated("membership before bootstrap")
                chain.observe(record)
        elif record.events:
            if not ready:
                raise Isolated("publication before enrollment")
            events[op] = chain.binding(record.membership)
    if not chain.versions:
        raise Isolated("no active dynamic membership")
    expected = _manifest(chain.producer, list(chain.versions[0].members.values()))
    if roster != _record(_ROSTER, expected):
        raise Isolated("bootstrap identity changed")
    _expect(q, chain.head)
    if flow.control.current()[1] != facts.tip:
        raise InFlight("producer changed while checking membership")
    return chain, events, facts


class Dynamic:
    """A publisher pins one version. Open a new handle after a configuration change."""

    @classmethod
    def enroll(cls, producer, subscribers):
        subscribers = tuple(subscribers)
        identity = _identity(producer)
        Timeline(identity).propose([_identity(c) for c in subscribers])
        if Relay(producer).queue.client.read("BR.GETV", _head(producer.sites[0].queue))[0] is None:
            Stream.enroll(producer, subscribers)
        return cls.upgrade(producer, subscribers)

    @classmethod
    def upgrade(cls, producer, subscribers):
        subscribers = tuple(subscribers)
        flow = Relay(producer)
        chain = Timeline(_identity(producer))
        record = chain.propose([_identity(c) for c in subscribers])
        initial = chain.observe(record)
        if flow.queue.client.read("BR.GETV", _head(flow.queue))[0] is None:
            legacy = Stream(producer)
            if legacy._members != initial.members:
                raise Isolated("upgrade needs the complete fixed roster")
            facts = Evidence(producer)
            if any(op.startswith(RESERVED) or r.job.startswith(RESERVED) or r.membership
                   for op,r in facts.completions.items()):
                raise Isolated("occupied P24 identity")
            for c in subscribers:
                legacy._open(c)
                Evidence(c).require_consistent()
            for eid in facts.require_consistent():
                legacy.audit(eid, subscribers)
            if any(job.startswith(RESERVED) for dead in (False,True)
                   for job in flow.queue.ids(dead=dead)):
                raise Isolated("reserved job exists")
            if producer.current()[1] != facts.tip:
                raise InFlight("stop the fixed publisher before migration")
            _install(flow, record, None, initial.token, legacy._roster)
        result = cls(producer)
        if result._chain.versions[0].record != record:
            raise Isolated("different original subscription plan")
        return result

    def __init__(self, producer):
        self._flow = Relay(producer)
        self._chain, _, _ = _replay(self._flow)
        self._active = self._chain.versions[-1]
        self.version = self._active.number
        self.consumers = tuple(self._active.members)
        self.queue = _VersionedPublisher(self._flow, self._active.token)

    def complete(self, *args, **kwargs):
        return self.queue.complete(*args, **kwargs)

    def _publication(self, eid, data=None):
        chain, events, facts = data or _replay(self._flow)
        _, op, index = self.queue.outbox._keys(eid)
        audited = self.queue.audit(op)
        if (op not in events or not audited or audited[0] != facts.completions[op]
                or index >= len(audited[0].events)):
            raise Isolated("unknown or damaged publication")
        return chain.versions[events[op]-1], audited[0]

    def version_of(self, eid):
        return self._publication(eid)[0].number

    def roster(self, eid):
        return tuple(self._publication(eid)[0].members)

    def pending(self, *, page_size=32):
        yield from self.queue.outbox.pending(page_size=page_size)

    def _current(self):
        chain, events, facts = _replay(self._flow)
        if chain.head != self._active.token:
            raise Isolated("stale membership plan")
        return chain, events, facts

    def status(self, control):
        chain, _, _ = _replay(self._flow)
        row = _identity(control)
        status = chain.status(row)
        flow = Relay(control)
        if status == "absent":
            if flow.queue.lookup(_ROSTER) is None:
                if _ROSTER in Evidence(control).completions:
                    raise Isolated("missing join record")
                return status
            _verify(flow, _join(chain,row))
            return "joining"
        _verify(flow, _registration(chain,row))
        return status

    def add(self, control):
        chain, _, _ = self._current()
        row = _identity(control)
        status = chain.status(row)
        if status == "active":
            _verify(Relay(control), _registration(chain,row))
            return self
        if status != "absent":
            raise Isolated("never reassign a previous dataset")
        record = chain.propose([*self._active.members.values(),row])
        proposed = chain.observe(record)
        # This reservation is local and permanent. Losing the producer CAS
        # grants no deliveries. A later explicit plan can reuse the same join.
        peer = Relay(control)
        registration = _join(chain,row)
        if peer.queue.lookup(_ROSTER) is None:
            state, _ = control.check(peer.generation)
            if any(marker(s["stamp"]).revision != state["generation"]-1 for s in state["sides"]):
                raise Isolated("use a fresh subscription")
            _append(peer.queue, registration)
        _verify(peer,registration)
        return self._activate(proposed)

    def _activate(self, proposed):
        _install(self._flow, proposed.record, self._active.token, proposed.token)
        fresh = Dynamic(self._flow.control)
        if fresh._active.token != proposed.token:
            raise InFlight("read the current producer history")
        return fresh

    def remove(self, control):
        chain, _, _ = self._current()
        row = _identity(control)
        if chain.status(row) != "active":
            raise Isolated("not an active subscription")
        _verify(Relay(control), _registration(chain,row))
        record = chain.propose(r for r in self._active.members.values() if r != row)
        return self._activate(chain.observe(record))


def _join(chain, row):
    return _record(_ROSTER, pack(["J24",chain.producer,row]))


def _registration(chain,row):
    if chain.joined[row[4]] == 1:
        return _record(_ROSTER, _manifest(chain.producer,list(chain.versions[0].members.values())))
    return _join(chain,row)
