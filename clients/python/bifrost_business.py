"""Binary business names live in a separate, queue-local key space."""
from dataclasses import dataclass
from types import EllipsisType
import json

MIN = -(2**63)
MAX = 2**63-1


class ConditionFailed(Exception):
    """A business precondition or a version comparison failed."""


@dataclass(frozen=True)
class SetValue:
    name: bytes
    value: bytes
    expected: bytes | None | EllipsisType = ...


@dataclass(frozen=True)
class Adjust:
    name: bytes
    delta: int
    minimum: int = MIN
    maximum: int = MAX


@dataclass(frozen=True)
class Check:
    name: bytes
    expected: bytes | None


def binary(value, limit=2**20):
    if not isinstance(value, bytes) or len(value) > limit:
        raise ValueError("expected bounded binary data")
    return value


def number(value):
    if type(value) is not int or not MIN <= value <= MAX:
        raise ValueError("expected a signed 64-bit integer")
    return value


def validate(changes):
    seen = set()
    for change in changes:
        if type(change) not in (SetValue, Check, Adjust):
            raise TypeError("expected SetValue, Check or Adjust")
        name = binary(change.name, 128)
        if not name or name in seen:
            raise ValueError("empty or duplicate business name")
        seen.add(name)
        if type(change) is Adjust:
            number(change.delta)
            if number(change.minimum) > number(change.maximum):
                raise ValueError("invalid bounds")
        else:
            if type(change) is SetValue:
                binary(change.value)
                if change.expected is ...:
                    continue
            if change.expected is not None:
                binary(change.expected)


def prepare(queue, changes):
    if not changes:
        return []
    validate(changes)
    keys = [queue.business_key(v.name) for v in changes]
    rows = queue.client.read("BR.MGETV", *keys)
    return plan(changes, keys, rows)


def plan(changes, keys, rows):
    """Evaluate already validated conditions against one backend snapshot."""
    plans = []
    for change, key, (value, token) in zip(changes, keys, rows, strict=True):
        if type(change) is Adjust:
            raw = b"0" if value is None else value
            try:
                if len(raw) > 20:
                    raise ValueError()
                before = number(int(raw))
                if str(before).encode() != raw:
                    raise ValueError()
                after = number(before + change.delta)
            except ValueError as exc:
                raise ConditionFailed(change.name) from exc
            if not change.minimum <= after <= change.maximum:
                raise ConditionFailed(change.name)
            plans.append((key, token, "KEEP", after))
        else:
            if change.expected is not ... and change.expected != value:
                raise ConditionFailed(change.name)
            if type(change) is Check:
                plans.append((key, token, "CHECK"))
            else:
                plans.append((key, token, "SET", change.value))
    return plans


class OperationConflict(Exception):
    """An operation ID already identifies a different business request."""


class InvalidRecord(Exception):
    """The stored business intent is not a valid canonical record."""


@dataclass(frozen=True)
class Event:
    topic: bytes
    payload: bytes


@dataclass(frozen=True)
class Completion:
    operation_id: bytes
    job: bytes
    result: bytes
    changes: tuple
    events: tuple[Event, ...] = ()
    membership: bytes = b""


def _wire(change):
    name = change.name.hex()
    if type(change) is Adjust:
        return ["add", name, change.delta, change.minimum, change.maximum]
    precondition = change.expected
    wanted = "*" if precondition is ... else None if precondition is None else precondition.hex()
    if type(change) is Check:
        return ["check", name, wanted]
    return ["set", name, change.value.hex(), wanted]


def _change(row):
    def expected(v):
        return ... if v == "*" else None if v is None else bytes.fromhex(v)

    match row:
        case ["add", name, delta, low, high]:
            return Adjust(bytes.fromhex(name), delta, low, high)
        case ["check", name, value]:
            return Check(bytes.fromhex(name), expected(value))
        case ["set", name, value, old]:
            return SetValue(bytes.fromhex(name), bytes.fromhex(value), expected(old))
        case _:
            raise ValueError("unknown action")


def encode(completion):
    c = completion
    if not binary(c.operation_id, 128) or not binary(c.job, 128) or len(c.changes)+2*len(c.events) > 6:
        raise ValueError("invalid identity or too many actions")
    validate(c.changes)
    row = ["B16", c.operation_id.hex(), c.job.hex(), binary(c.result).hex(),
           [_wire(change) for change in c.changes]]
    if c.events:
        events = []
        for event in c.events:
            if type(event) is not Event or not binary(event.topic, 128):
                raise ValueError("invalid event")
            events.append([event.topic.hex(), binary(event.payload).hex()])
        row.append(events)
    if binary(c.membership,40):
        if len(c.membership)!=40 or not any(c.membership[:8]) or not c.events:
            raise ValueError("invalid event membership")
        row[0] = "B24"
        row.append(c.membership.hex())
    return binary(json.dumps(row, separators=(",", ":")).encode("ascii"))


def decode(operation_id, raw):
    try:
        tag, name, job, result, rows, *rest = json.loads(raw)
        membership = bytes.fromhex(rest[1]) if tag=="B24" and len(rest)==2 else b""
        events = tuple(Event(bytes.fromhex(t), bytes.fromhex(p))
                       for t, p in (rest[0] if rest else []))
        c = Completion(bytes.fromhex(name), bytes.fromhex(job), bytes.fromhex(result),
                       tuple(map(_change, rows)), events, membership)
        if operation_id != c.operation_id or encode(c) != raw:
            raise ValueError("noncanonical record")
        return c
    except (ValueError, TypeError, RecursionError) as exc:
        raise InvalidRecord(operation_id) from exc
