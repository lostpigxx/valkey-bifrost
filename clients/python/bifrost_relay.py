"""One durable route per source queue. No implicit retry of uncertain writes."""
from dataclasses import dataclass
import secrets
import zlib

from bifrost_inbox import EventKey, Intent, decode, name, match, OperationConflict, scan
from bifrost_business import ConditionFailed, InvalidRecord
from bifrost_queue import InvalidState, LostLease


class Pending(Exception):
    """A dispatch may still commit. Check again or explicitly fence that attempt."""


class Diverged(Exception):
    """The two histories are inconsistent. Stop dispatch and reconcile offline."""


@dataclass(frozen=True)
class Attempt:
    phase: bytes
    nonce: bytes
    intent: Intent

    def encode(self):
        body = self.phase+self.nonce+self.intent.encode()
        return body+zlib.crc32(body).to_bytes(4, "big")

    @classmethod
    def parse(cls, raw, key):
        if raw is None:
            return None
        body = raw[:-4]
        if (len(body) < 18 or body[:1] not in (b"S", b"R", b"D")
                or zlib.crc32(body).to_bytes(4, "big") != raw[-4:]):
            raise InvalidRecord(key)
        return cls(body[:1], body[1:17], decode(body[17:], key))


class Worker:
    """Use one stable source name, destination and consumer for this queue."""

    def __init__(self, queue, inbox, *, source, consumer):
        self.queue = queue
        self.box = queue.outbox
        self.inbox = inbox
        self.source = source
        self.consumer = consumer
        self.binding = b":".join([b"R17", name(source), name(consumer), inbox.destination])
        self.config = queue.prefix+b"route"
        self.prefix = queue.prefix+b"relay:"

    def key(self, event_id):
        self.box._keys(event_id)
        return EventKey(self.source, self.consumer, event_id)

    def journal_key(self, event_id):
        return self.prefix+event_id[len(self.box.prefix):]

    def _load(self, event_id):
        key = self.key(event_id)
        marker = self.journal_key(event_id)
        config, row = self.queue.client.read("BR.MGETV", self.config, marker)
        if config[0] is not None and config[0] != self.binding:
            raise OperationConflict(key)
        if row[0] is not None and config[0] is None:
            raise Diverged(key)
        return Attempt.parse(row[0], key), config, row[1]

    def _write(self, delivery, snapshot, attempt):
        _, config, version = snapshot
        eid = delivery.event_id
        state = self.box._owned(delivery)
        if state.event != attempt.intent.event or attempt.intent.key != self.key(eid):
            raise OperationConflict(eid)
        keys, _, _ = self.box._keys(eid)
        lease, event, op = state.versions
        done = attempt.phase == b"D"
        route = ("SET", self.binding) if config[0] is None else ("CHECK",)
        action = ("SET", b"delivered") if done else ("CHECK",)
        answer = self.queue.client.applyv(
            (self.journal_key(eid), version, "SET", attempt.encode()),
            (self.config, config[1], *route),
            (keys[0], lease, "DEL" if done else "CHECK"),
            (keys[1], event, *action), (keys[2], op, "CHECK"),
            label=b"relay:"+attempt.phase+attempt.nonce)
        if not answer.applied:
            self.box._owned(delivery)
            raise ConditionFailed(eid)
        return answer

    def _confirm(self, delivery, attempt):
        # Read actual target evidence, including on takeover after a lost reply.
        if match(attempt.intent, self.inbox.lookup(attempt.intent.key)) is None:
            raise Pending(attempt.intent.key)
        current = self._load(delivery.event_id)
        if current[0] != attempt:
            raise LostLease(delivery.event_id)
        self._write(delivery, current, Attempt(b"D", attempt.nonce, attempt.intent))
        return attempt.intent

    def process(self, delivery, *, changes=(), result=b""):
        intent = Intent(self.key(delivery.event_id), delivery.event, changes, result)
        intent.encode()
        self.box._owned(delivery)
        snapshot = self._load(delivery.event_id)
        previous = snapshot[0]
        if previous is not None:
            match(intent, previous.intent)
            if previous.phase == b"S":
                return self._confirm(delivery, previous)
            if previous.phase != b"R":
                raise InvalidState(delivery.event_id)
            if not self.inbox.retired(previous.intent, previous.nonce):
                raise Diverged(intent.key)
        if self.inbox.lookup(intent.key) is not None:
            raise Diverged(intent.key)
        attempt = Attempt(b"S", secrets.token_bytes(16), intent)
        self._write(delivery, snapshot, attempt)
        self.box._owned(delivery)
        self.inbox.consume(intent, attempt.nonce)
        return self._confirm(delivery, attempt)

    def resume(self, delivery):
        """Only confirm an existing dispatch. Never submit target changes here."""
        self.box._owned(delivery)
        attempt = self._load(delivery.event_id)[0]
        if attempt is None or attempt.phase != b"S":
            raise InvalidState(delivery.event_id)
        return self._confirm(delivery, attempt)

    def attempt(self, event_id):
        """Read the durable source intent, including the nonce needed for retirement."""
        return self._load(event_id)[0]

    def lookup(self, event_id):
        """Return target evidence for this route without submitting any write."""
        previous = self.attempt(event_id)
        found = self.inbox.lookup(self.key(event_id))
        if previous is None:
            if found is not None:
                raise Diverged(event_id)
            return None
        if ((previous.phase == b"D" and found is None)
                or (previous.phase == b"R" and found is not None)):
            raise Diverged(event_id)
        return match(previous.intent, found)

    def deliver(self, event_id, ms, *, changes=(), result=b""):
        previous = self.attempt(event_id)
        changes = tuple(changes)
        if previous is not None:
            match(Intent(previous.intent.key, previous.intent.event, changes, result), previous.intent)
        delivery = self.box.claim(event_id, ms)
        if delivery is None:
            return None
        return self.process(delivery, changes=changes, result=result)

    def retire(self, delivery, nonce):
        """Explicitly block one missing dispatch before permitting a fresh attempt."""
        self.box._owned(delivery)
        snapshot = self._load(delivery.event_id)
        attempt = snapshot[0]
        if attempt is None or attempt.phase != b"S" or attempt.nonce != nonce:
            raise InvalidState(delivery.event_id)
        if self.inbox.retire(attempt.intent, nonce) is not None:
            return self._confirm(delivery, attempt)
        self._write(delivery, snapshot, Attempt(b"R", nonce, attempt.intent))
        return None

    def audit(self, event_id, expected=None):
        """Bracket the target read with source version checks. No remote writes."""
        key = self.key(event_id)
        if expected is not None and expected.key != key:
            raise ValueError("wrong expected identity")
        before = self._load(event_id)
        event = self.box.state(event_id)
        found = self.inbox.lookup(key)
        attempt = before[0]
        missing_fence = (attempt is not None and attempt.phase == b"R"
                         and not self.inbox.retired(attempt.intent, attempt.nonce))
        if event != self.box.state(event_id) or before != self._load(event_id):
            raise ConditionFailed(event_id)
        if missing_fence:
            return "missing_fence"
        if expected is not None:
            match(expected, found)
            if attempt is not None:
                match(expected, attempt.intent)
        if event is None:
            if attempt is not None:
                raise InvalidState(event_id)
            if found is not None:
                return "orphan_target"
            return "lost_both" if expected is not None else "absent"
        for item in (found, expected, attempt.intent if attempt else None):
            if item is not None and item.event != event.event:
                raise OperationConflict(key)
        if attempt is not None:
            match(attempt.intent, found)
        if expected is not None and found is None:
            return "missing_target"
        if event.delivered:
            if attempt is None or attempt.phase != b"D":
                return "untracked_ack"
            return "delivered" if found is not None else "missing_target"
        if attempt is None:
            return "new" if found is None else "untracked_target"
        if attempt.phase == b"S":
            return "pending" if found is None else "confirmable"
        if attempt.phase == b"R":
            return "retired" if found is None else "untracked_target"
        raise InvalidState(event_id)

    def reconcile(self, expected=(), *, page_size=32):
        """Offline inventory of both sides plus independently retained committed intents."""
        if type(page_size) is not int or not 1 <= page_size <= 128:
            raise ValueError("invalid page size")
        baseline = {}
        for intent in expected:
            eid = intent.key.event_id
            if intent.key != self.key(eid):
                raise ValueError("foreign checkpoint")
            match(intent, baseline.get(eid))
            baseline[eid] = intent
        names = set(baseline)
        names.update(self.inbox.events(self.source, self.consumer, self.box.prefix, page_size))
        for root in (self.box.prefix, self.prefix, self.queue.prefix+b"delivery:"):
            for k in scan(self.queue.client, root, page_size):
                names.add(self.box.prefix+k[len(root):])
        # Also detect missing event and relay keys from the original completion.
        root = self.queue.prefix+b"op:"
        for k in scan(self.queue.client, root, page_size):
            op = bytes.fromhex(k[len(root):].decode("ascii"))
            if self.queue._operation_key(op) != k:
                raise InvalidRecord(k)
            record = self.queue.lookup(op)
            if record is None:
                raise ConditionFailed(op)
            names.update(self.box.event_id(op, i) for i in range(len(record.events)))
        return {eid: self.audit(eid, baseline.get(eid)) for eid in sorted(names)}
