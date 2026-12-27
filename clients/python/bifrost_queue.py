"""Small same-slot work queue. All state changes use Bifrost conditional writes."""
from dataclasses import dataclass
import secrets

from bifrost import Client, Ticket, Unresolved
import bifrost_business as business


class LostLease(Exception):
    """The caller must stop using this handle."""


class InvalidState(Exception):
    """Inconsistent records in the queue's reserved namespace."""


@dataclass(frozen=True)
class Lease:
    queue: bytes
    job: bytes
    payload: bytes
    attempt: int
    owner: bytes
    version: bytes


@dataclass(frozen=True)
class State:
    payload: bytes | None
    lease: bytes | None
    attempt: int
    limit: int
    result: bytes | None
    dead: bytes | None
    versions: tuple[bytes, ...]


def _id(value):
    if not isinstance(value, bytes) or not 1 <= len(value) <= 128:
        raise ValueError("queue and job IDs must be 1..128 bytes")
    return value.hex().encode()


def _counter(attempt, limit):
    if type(limit) is not int or not 1 <= limit <= 1000000 or not 0 <= attempt <= limit:
        raise ValueError("invalid attempt limit")
    return f"{attempt}/{limit}".encode()


def _duration(ms):
    if type(ms) is not int or ms <= 0:
        raise ValueError("expected positive lease duration in milliseconds")
    return ms


class Queue:
    """No FIFO ordering. A worker must tolerate redelivery after lease expiry."""

    def __init__(self, client: Client, name: bytes):
        self.client = client
        self.name = name
        self.prefix = b"{bfq:" + _id(name) + b"}:"

    def _keys(self, job):
        suffix = b":" + _id(job)
        return tuple(self.prefix+part+suffix for part in
                     (b"job", b"lease", b"count", b"done", b"dead"))

    def state(self, job: bytes) -> State:
        data = self.client.read("BR.MGETV", *self._keys(job))
        payload, owner, count, done, dead = [row[0] for row in data]
        if (sum(v is not None for v in (payload, done, dead)) > 1
                or (payload is None) != (count is None)
                or owner is not None and (len(owner) != 16 or payload is None)):
            raise InvalidState(job)
        attempt = limit = 0
        if count is not None:
            try:
                attempt, limit = map(int, count.split(b"/"))
                if _counter(attempt, limit) != count or (owner is not None and attempt == 0):
                    raise ValueError()
            except ValueError as exc:
                raise InvalidState(job) from exc
        return State(payload, owner, attempt, limit, done, dead, tuple(row[1] for row in data))

    def business_key(self, name: bytes) -> bytes:
        return self.prefix + b"data:" + _id(name)

    def _terms(self, job, state, actions):
        # Cover the whole observation, including absent terminal records.
        keys = self._keys(job)
        indices = list(actions) + [i for i in range(len(keys)) if i not in actions]
        return [(keys[i], state.versions[i], *actions.get(i, ("CHECK",))) for i in indices]

    def _transition(self, job, state, actions, label, *, grant=False):
        terms = self._terms(job, state, actions)
        send = self.client.applyv if grant else self.client.apply
        return send(*terms, label=label)

    def enqueue(self, job: bytes, payload: bytes, *, limit=3) -> bool:
        if not isinstance(payload, bytes):
            raise TypeError("expected a binary payload")
        count = _counter(0, limit)
        state = self.state(job)
        if any(v is not None for v in (state.payload, state.result, state.dead)):
            return False
        return self._transition(job, state, {0: ("SET", payload), 2: ("SET", count)}, b"enqueue").applied

    def ids(self, *, dead=False, page_size=32):
        """Candidates only. Each acquisition revalidates the complete record."""
        prefix = self.prefix + (b"dead:" if dead else b"job:")
        cursor = b"0"
        while True:
            cursor, names = self.client.read("BR.SLOTSCAN", prefix, cursor, "MATCH", prefix+b"*",
                                             "COUNT", page_size, "TYPE", "string")
            for name in names:
                suffix = name[len(prefix):]
                try:
                    job = bytes.fromhex(suffix.decode("ascii"))
                    if not name.startswith(prefix) or _id(job) != suffix:
                        raise ValueError()
                except ValueError as exc:
                    raise InvalidState(name) from exc
                yield job
            if cursor == b"0":
                return

    def take(self, ms: int) -> Lease | None:
        _duration(ms)
        for job in self.ids():
            lease = self.claim(job, ms)
            if lease is not None:
                return lease
        return None

    def claim(self, job: bytes, ms: int) -> Lease | None:
        _duration(ms)
        state = self.state(job)
        if state.payload is None or state.lease is not None:
            return None
        if state.attempt == state.limit:
            self._dead_letter(job, state)
            return None
        owner = secrets.token_bytes(16)
        actions = {1: ("PX", ms, owner), 2: ("SET", _counter(state.attempt+1, state.limit))}
        answer = self._transition(job, state, actions, b"claim:"+owner, grant=True)
        if not answer.applied:
            return None
        return self._handle(job, owner, answer.versions[0])

    def _handle(self, job, owner, version):
        state = self.state(job)
        if state.lease != owner or state.payload is None or state.versions[1] != version:
            raise LostLease(job)
        return Lease(self.name, job, state.payload, state.attempt, owner, state.versions[1])

    def recover_claim(self, job: bytes, ticket: Ticket) -> Lease | None:
        """Only the matching journal entry and a still-live claim can resume."""
        return self._recover_grant(job, ticket, b"claim:")

    def recover_renew(self, job: bytes, ticket: Ticket) -> Lease | None:
        return self._recover_grant(job, ticket, b"renew:")

    def _recover_grant(self, job, ticket, prefix):
        result = self.client.resolve(ticket.id)
        if (result.ticket != ticket or ticket.key != self._keys(job)[1]
                or ticket.command not in (b"BR.APPLY", b"BR.APPLYV")
                or not ticket.label.startswith(prefix) or len(ticket.label) != len(prefix)+16):
            raise ValueError("ticket does not identify this grant")
        if not result.applied:
            return None
        if not result.versions:
            raise LostLease(job)
        return self._handle(job, ticket.label[len(prefix):], result.versions[0])

    def _owned(self, lease):
        if lease.queue != self.name:
            raise LostLease(lease.job)
        state = self.state(lease.job)
        if (state.lease is None or state.lease != lease.owner or state.versions[1] != lease.version
                or state.attempt != lease.attempt or state.payload != lease.payload):
            raise LostLease(lease.job)
        return state

    def renew(self, lease: Lease, ms: int) -> Lease:
        _duration(ms)
        state = self._owned(lease)
        # A receipt for the previous grant must never follow a renewal.
        owner = secrets.token_bytes(16)
        answer = self._transition(lease.job, state, {1: ("PX", ms, owner)}, b"renew:"+owner, grant=True)
        if not answer.applied:
            raise LostLease(lease.job)
        return self._handle(lease.job, owner, answer.versions[0])

    def _finish_terms(self, lease, result, changes):
        state = self._owned(lease)
        actions = {1: ("DEL",), 0: ("DEL",), 2: ("DEL",), 3: ("SET", result)}
        return self._terms(lease.job, state, actions) + business.prepare(self, changes)

    def ack(self, lease: Lease, result: bytes = b"", *, changes=()):
        if not isinstance(result, bytes):
            raise TypeError("expected a binary result")
        changes = tuple(changes)
        if len(changes) > 7:
            raise ValueError("at most seven business actions")
        terms = self._finish_terms(lease, result, changes)
        send = self.client.applyv if changes else self.client.apply
        answer = send(*terms, label=b"ack")
        if not answer.applied:
            if changes:
                self._owned(lease)
                raise business.ConditionFailed(lease.job)
            raise LostLease(lease.job)
        return answer

    def _dead_letter(self, job, state):
        actions = {0: ("DEL",), 2: ("DEL",), 4: ("SET", state.payload)}
        if state.lease is not None:
            actions[1] = ("DEL",)
        return self._transition(job, state, actions, b"dead")

    def nack(self, lease: Lease):
        state = self._owned(lease)
        if state.attempt == state.limit:
            answer = self._dead_letter(lease.job, state)
        else:
            answer = self._transition(lease.job, state, {1: ("DEL",)}, b"nack")
        if not answer.applied:
            raise LostLease(lease.job)
        return answer

    def redrive(self, job: bytes, *, limit=3) -> bool:
        count = _counter(0, limit)
        state = self.state(job)
        if state.dead is None:
            return False
        actions = {4: ("DEL",), 0: ("SET", state.dead), 2: ("SET", count)}
        return self._transition(job, state, actions, b"redrive").applied

    def _operation_key(self, operation_id):
        return self.prefix + b"op:" + _id(operation_id)

    def lookup(self, operation_id):
        """A snapshot of a permanent business record, independent of request expiry."""
        raw, _ = self.client.read("BR.GETV", self._operation_key(operation_id))
        return None if raw is None else business.decode(operation_id, raw)

    @property
    def outbox(self):
        from bifrost_outbox import Outbox
        return Outbox(self)

    def _completion(self, operation_id, job, result, changes, events):
        return business.Completion(operation_id, job, result, changes, events)

    def complete(self, lease, *, operation_id, changes=(), result=b"", events=()):
        if lease.queue != self.name:
            raise LostLease(lease.job)
        outcome = self._completion(operation_id, lease.job, result, tuple(changes), tuple(events))
        data = business.encode(outcome)
        key = self._operation_key(operation_id)

        def existing(raw):
            if raw != data:
                business.decode(operation_id, raw)
                raise business.OperationConflict(operation_id)
            return outcome

        raw, version = self.client.read("BR.GETV", key)
        if raw is not None:
            return existing(raw)
        try:
            terms = self._finish_terms(lease, result, outcome.changes)
            terms.append((key, version, "SET", data))
            if outcome.events:
                terms.extend(self.outbox.stage(outcome))
            applied = self.client.applyv(*terms, label=b"complete:"+operation_id)
            if applied.applied:
                return outcome
            self._owned(lease)
            raise business.ConditionFailed(lease.job)
        except (LostLease, business.ConditionFailed):
            # A competing submitter may have finished after the first lookup.
            saved, _ = self.client.read("BR.GETV", key)
            if saved is None:
                raise
            return existing(saved)

    def audit(self, operation_id):
        """Check the completion, task and delivery states together in one final snapshot."""
        key = self._operation_key(operation_id)
        raw, token = self.client.read("BR.GETV", key)
        if raw is None:
            return None
        record = business.decode(operation_id, raw)
        box = self.outbox
        keys = [key, *self._keys(record.job)]
        for index in range(len(record.events)):
            event_id = box.event_id(operation_id, index)
            keys.extend(box._keys(event_id)[0][:2])
        rows = self.client.read("BR.MGETV", *keys)
        if rows[0] != [raw, token]:
            raise business.ConditionFailed(operation_id)
        if [v for v, _ in rows[1:6]] != [None, None, None, record.result, None]:
            raise InvalidState(record.job)
        statuses = []
        for i in range(6, len(rows), 2):
            (owner, _), (status, _) = rows[i:i+2]
            if status not in (b"pending", b"delivered"):
                raise InvalidState(keys[i+1])
            if owner is not None and (len(owner) != 16 or status == b"delivered"):
                raise InvalidState(keys[i])
            statuses.append("leased" if owner is not None else status.decode("ascii"))
        return record, tuple(statuses)

    def recover_complete(self, ticket: Ticket):
        """Settle the request against the live backend, then verify the business marker."""
        reply = self.client.resolve(ticket.id, refresh=True)
        prefix = b"complete:"
        if (reply.ticket != ticket or ticket.command != b"BR.APPLYV"
                or not ticket.label.startswith(prefix)
                or not ticket.key.startswith(self.prefix+b"lease:")):
            raise ValueError("ticket does not identify a completion")
        if not reply.applied:
            return None
        audited = self.audit(ticket.label[len(prefix):])
        if audited is None or ticket.key != self._keys(audited[0].job)[1]:
            raise Unresolved(ticket, "missing or inconsistent business result")
        return audited[0]
