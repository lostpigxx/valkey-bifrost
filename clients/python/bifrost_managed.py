"""Immutable operation identity on the producer, independent of each transport ticket."""
from dataclasses import asdict, replace
from hashlib import sha256
import json

from bifrost_business import OperationConflict
from bifrost_control import pack
from bifrost_dataset import Isolated, InFlight
from bifrost_dynamic import Dynamic, _expect, _head
from bifrost_members import plan
from bifrost_recovery import inspect
from bifrost_subscriptions import _append, _identity, _record
from bifrost_versions import RESERVED, _route

PLAN = RESERVED + b"plan25:"
SIGNED = b"M25"


def key(oid):
    if not isinstance(oid, bytes) or not 1 <= len(oid) <= 64:
        raise ValueError("operation id must contain 1..64 bytes")
    return PLAN + oid


def _expected(chain, action, row):
    _route(row)
    if action == "add" and chain.status(row) == "absent":
        return chain.propose([*chain.versions[-1].members.values(), row])
    if action == "remove" and chain.status(row) == "active":
        return chain.propose(r for r in chain.versions[-1].members.values() if r != row)
    if action == "exit" and chain.status(row) == "draining":
        return chain.exit_record(row)
    raise Isolated("inapplicable change")


def _decision(plan_record, record):
    oid = plan_record.operation_id[len(PLAN):]
    prefix = SIGNED + bytes([len(oid)]) + oid + sha256(plan_record.result).digest()
    return replace(record, result=prefix + record.result)


def observe(chain, record):
    """Called only after control evidence and physical op/done have matched."""
    if not record.operation_id.startswith(PLAN) and not record.result.startswith(SIGNED):
        return chain.observe(record)
    try:
        if not chain.versions:
            raise Isolated("management before activation")
        if record.operation_id.startswith(PLAN):
            oid = record.operation_id[len(PLAN):]
            tag, producer, row, action, head, generations = json.loads(record.result)
            if (tag != "P25" or producer != chain.producer or head != chain.head.hex()
                    or type(generations) is not list or len(generations) != 2
                    or not all(type(g) is int and g > 0 for g in generations)
                    or oid in chain.plans or record != _record(key(oid), pack(
                        [tag, producer, row, action, head, generations]))):
                raise Isolated("invalid operation registration")
            _expected(chain, action, row)
            chain.plans[oid] = record
            return
        oid = record.result[4:4+record.result[3]]
        saved = chain.plans[oid]
        _, _, row, action, head, _ = json.loads(saved.result)
        plain = _expected(chain, action, row)
        if (chain.head.hex() != head or record != _decision(saved, plain)
                or oid in chain.decisions):
            raise Isolated("decision outside the approved version")
        chain.observe(plain)
        chain.decisions[oid] = chain.head.hex()
    except (ValueError, KeyError, IndexError, TypeError, RecursionError) as exc:
        raise Isolated("invalid managed history") from exc


class _Approved(Dynamic):
    def _change(self, record):
        return _decision(self.registration, record)


def _token(fields):
    return sha256(pack(fields)).hexdigest()


def proposal(p, member, oid, action):
    """Read-only. A P24 approval alone cannot authorize a P25 operation."""
    key(oid)
    stream = Dynamic(p)
    if oid in stream._chain.plans:
        return operation(p, member, oid, action)
    change = plan(stream, member, action)
    entry = ["P25", change["producer"], change["member"], action,
             change["before"], change["generations"]]
    return dict(id=oid.hex(), state="proposed", entry=entry,
                approval=_token(["register", oid.hex(), entry]))


def register(p, member, oid, action, approval):
    """Reserve the ID and immutable arguments before touching the candidate."""
    candidate = proposal(p, member, oid, action)
    if candidate["state"] != "proposed":
        return candidate
    if candidate["approval"] != approval:
        raise Isolated("different registration")
    stream = Dynamic(p)
    entry = candidate["entry"]
    token = bytes.fromhex(entry[4])
    if stream._active.token != token or stream._flow.generation != entry[5][0]:
        raise InFlight("producer changed")
    member.check(entry[5][1])
    q = stream.queue
    _append(q, _record(key(oid), pack(entry)),
            extra=[(_head(q), _expect(q, token), "CHECK")])
    return operation(p, member, oid, action)


def operation(p, member, oid, action=None):
    """Describe only. A missing original receipt never authorizes a resend."""
    key(oid)
    result = dict(id=oid.hex())
    frontier = [c.current()[1] for c in (p, member)]
    diagnoses = [asdict(inspect(c)) for c in (p, member)]
    if any(d["outcome"] != "clear" for d in diagnoses):
        return dict(result, state="blocked", routes=diagnoses)
    stream = Dynamic(p)
    chain = stream._chain
    record = chain.plans.get(oid)
    if record is None:
        return dict(result, state="unobserved")
    _, _, row, verb, head, generations = json.loads(record.result)
    if row != _identity(member) or (action is not None and verb != action):
        raise OperationConflict(oid)
    status = stream.status(member)
    result.update(action=verb, member=row, status=status, before=head,
                  current=chain.head.hex(), version=stream.version)
    if oid in chain.decisions:
        token = chain.decisions[oid]
        result.update(state="committed", decision=token, effective_version=int(token[:16], 16))
    elif head != chain.head.hex() or (verb == "exit" and status == "exited"):
        result.update(state="conflict")
    elif generations != [c.current()[0]["generation"] for c in (p, member)]:
        result.update(state="fenced")
    else:
        result.update(state="ready", tips=frontier)
        result["approval"] = _token(["continue", record.result.hex(), result])
    if [c.current()[1] for c in (p, member)] != frontier:
        raise InFlight("observation changed")
    return result


def advance(p, member, oid, approval):
    """Execute one explicitly approved continuation. Never settle a pending write here."""
    stream = _Approved(p)
    decision = operation(p, member, oid)
    if decision["state"] == "committed":
        return decision
    if decision["state"] != "ready" or decision["approval"] != approval:
        raise Isolated("no matching continuation")
    stream.registration = stream._chain.plans.get(oid)
    if (not stream.registration or stream._active.token.hex() != decision["before"]
            or [c.current()[1] for c in (p, member)] != decision["tips"]):
        raise InFlight("operation changed")
    getattr(stream, decision["action"])(member)
    return operation(p, member, oid)
