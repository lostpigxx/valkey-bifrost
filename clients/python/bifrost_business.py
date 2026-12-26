"""Binary business names live in a separate, queue-local key space."""
from dataclasses import dataclass
from types import EllipsisType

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
