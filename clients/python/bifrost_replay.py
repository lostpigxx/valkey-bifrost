"""Explicit read-only history selection and ordered reconstruction into a fresh route."""
from hashlib import sha256
import json

from bifrost_audit import balances
from bifrost_business import _wire, _change, encode, validate, plan as evaluate
from bifrost_control import marker, pack
from bifrost_dataset import Isolated, InFlight
from bifrost_dynamic import Dynamic
from bifrost_evidence import Evidence
from bifrost_guard import Relay
from bifrost_inbox import Intent
from bifrost_relay import Pending
from bifrost_subscriptions import _ROSTER, _record, _append, _verify, _identity
from bifrost_versions import _route


def _projection(flow, digest, eid, event, changes, result):
    op = sha256(b"projection26:"+digest+eid).digest()
    row = _record(op, eid, (event,))
    encode(row)
    key = flow.box.event_id(op, 0)
    intent = Intent(flow.key(key), event, changes, result)
    intent.encode()
    return row, key, intent


def _originals(stream, data, old):
    chain, events, facts = data
    identity = _identity(old)
    if chain.identities.get(identity[4]) != identity:
        raise Isolated("foreign rebuild source")
    stream.status(old)
    proof = Evidence(old)
    actual = proof.require_consistent()
    balances(old, proof)
    obligations = {}
    for op, number in events.items():
        if chain.versions[number-1].members.get(old.consumer) != identity:
            continue
        for i in range(len(facts.completions[op].events)):
            eid = stream.queue.outbox.event_id(op,i)
            sub = stream._view(eid,data).subscribe(old)
            _, key, status = sub._read(eid)
            if status != "delivered" or sub.lookup(eid) != proof.accepted.get(key):
                raise Pending(eid)
            obligations[key] = eid
    if set(obligations) != set(actual) or set(actual) != set(proof.accepted):
        raise Isolated("unexplained credit")
    # Preserve the order of target commits, not the order of publication.
    return [(obligations[k], intent.changes, intent.result)
            for k,intent in proof.accepted.items()]


def _manifest(source, destination, items, old):
    producer, target = _identity(source), _identity(destination)
    _route(target)
    stream = Dynamic(source)
    data = stream._current()
    if set(target[4:]) & data[0].datasets:
        raise Isolated("replay must use two new datasets")
    if old is not None:
        if items is not None:
            raise ValueError("no overrides for rebuild")
        items = _originals(stream, data, old)
    elif items is None:
        raise ValueError("explicit, ordered selection required")
    rows, seen, projected = [], set(), {}
    for eid, changes, result in items:
        if eid in seen or len(rows)>=128:
            raise ValueError("expected at most 128 different events")
        seen.add(eid)
        changes = tuple(changes)
        validate(changes)
        if len(changes)>9:
            raise ValueError("too many actions")
        keys = [c.name for c in changes]
        for k, _, op, *args in evaluate(changes,keys,[(projected.get(k),None) for k in keys]):
            if op != "CHECK":
                projected[k] = str(args[0]).encode() if op == "KEEP" else args[0]
        version, record = stream._publication(eid,data)
        rows.append([eid.hex(),version.token.hex(),sha256(encode(record)).hexdigest(),
                     [_wire(c) for c in changes], result.hex()])
    if not rows:
        raise ValueError("empty replay")
    return ["R26",producer,target,_identity(old) if old else None,rows]


def plan(source, destination, items=None, *, old=None):
    """Each item is (original event ID, changes, result). Never publish into an existing member."""
    paths = [source,destination]+([old] if old else [])
    tips = [c.current()[1] for c in paths]
    state, _ = destination.check()
    if any(marker(s["stamp"]).revision != state["generation"]-1 for s in state["sides"]):
        raise Isolated("expected a fresh destination")
    body = _manifest(source,destination,items,old)
    raw = pack(body)
    encode(_record(_ROSTER,raw))
    flow = Relay(destination)
    digest = sha256(raw).digest()
    _entries(Dynamic(source),flow,body,digest)
    if tips != [c.current()[1] for c in paths]:
        raise InFlight("a planning input changed")
    return dict(manifest=body, approval=sha256(pack([body,tips])).hexdigest())


def _entries(stream, flow, body, digest):
    data = stream._current()
    entries = {}
    if not 1 <= len(body[4]) <= 128:
        raise Isolated("invalid replay size")
    for name,token,fingerprint,actions,value in body[4]:
        eid = bytes.fromhex(name)
        version, rec = stream._publication(eid,data)
        if (eid.hex()!=name or eid in entries or version.token.hex()!=token
                or sha256(encode(rec)).hexdigest()!=fingerprint):
            raise Isolated("changed historical source")
        event = rec.events[stream.queue.outbox._keys(eid)[2]]
        changes = tuple(map(_change,actions))
        result = bytes.fromhex(value)
        if ([_wire(c) for c in changes]!=actions or len(changes)>9 or value!=result.hex()):
            raise Isolated("invalid replay parameters")
        entries[eid] = _projection(flow,digest,eid,event,changes,result)
    return entries


def create(source, destination, approval, items=None, *, old=None):
    checked = plan(source,destination,items,old=old)
    if checked["approval"] != approval:
        raise Isolated("stale replay approval")
    relay = Relay(destination)
    _append(relay.queue,_record(_ROSTER,pack(checked["manifest"])))
    return Replay(source,destination)


class Replay:
    """One dedicated route per sealed selection. Never write the original source or inbox."""
    def __init__(self, source, destination):
        self.flow = Relay(destination)
        self.source = source
        self.registration = self.flow.queue.lookup(_ROSTER)
        if not self.registration:
            raise Isolated("missing replay plan")
        _verify(self.flow,self.registration)
        raw = self.registration.result
        body = json.loads(raw)
        if (not isinstance(body,list) or len(body)!=5 or body[:3]!=["R26",_identity(source),
                _identity(destination)] or pack(body)!=raw or self.registration!=_record(_ROSTER,raw)):
            raise Isolated("wrong replay binding")
        self.body = body
        self.digest = sha256(raw).digest()

    def _check(self):
        self.flow.control.check(self.flow.generation)
        tips = [c.current()[1] for c in (self.source,self.flow.control)]
        _verify(self.flow,self.registration)
        entries = _entries(Dynamic(self.source), self.flow, self.body, self.digest)
        proof = Evidence(self.flow.control)
        actual = proof.require_consistent()
        states, allowed, next_event = {}, {_ROSTER}, None
        for eid,(row,key,intent) in entries.items():
            status = actual.get(key,"absent")
            if status!="absent":
                allowed.add(row.operation_id)
                if (proof.completions.get(row.operation_id)!=row or next_event is not None
                        or key in proof.attempts and proof.attempts[key].intent!=intent):
                    raise Isolated("misordered or inconsistent projection")
            if status!="delivered" and next_event is None:
                next_event = eid
            states[eid.hex()] = status
        if set(proof.completions)!=allowed:
            raise Isolated("unrelated completion")
        pending = (entries[next_event][1] if next_event and states[next_event.hex()]=="pending"
                   else None)
        result = dict(plan=self.digest.hex(), events=states,
                      nonce=proof.attempts[pending].nonce.hex() if pending else None,
                      balances=balances(self.flow.control,proof),
                      next=next_event.hex() if next_event else None)
        if tips != [c.current()[1] for c in (self.source,self.flow.control)]:
            raise InFlight("replay changed during verification")
        return result, entries

    def status(self):
        return self._check()[0]

    def step(self, ms=60000, *, retire=None):
        report, entries = self._check()
        name = report["next"]
        if name is None:
            return report
        row,key,intent = entries[bytes.fromhex(name)]
        state = report["events"][name]
        if retire is not None:
            if state!="pending" or self.flow.attempt(key).nonce!=retire:
                raise Isolated("wrong retirement")
        elif state=="pending":
            raise Pending(key)
        if state=="absent":
            _append(self.flow.queue,row,binding=self.registration)
        handle = self.flow.box.claim(key,ms)
        if not handle:
            raise InFlight("held lease or concurrent advance")
        if state=="confirmable":
            self.flow.resume(handle)
        elif state=="pending":
            if self.flow.retire(handle,retire) is None:
                self.flow.box.nack(handle)
        else:
            self.flow.process(handle,changes=intent.changes,result=intent.result)
        return self.status()


def main():
    import sys
    from argparse import ArgumentParser
    from pathlib import Path
    from bifrost_admin import connect
    from bifrost import Unresolved

    parser = ArgumentParser(description=__doc__)
    parser.add_argument("producer")
    parser.add_argument("destination")
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("plan","create"):
        command = commands.add_parser(name)
        group = command.add_mutually_exclusive_group(required=True)
        group.add_argument("--rebuild")
        group.add_argument("--selection",type=Path)
        if name=="create":
            command.add_argument("--approval",required=True)
    commands.add_parser("status")
    step = commands.add_parser("step")
    step.add_argument("--plan",required=True)
    step.add_argument("--retire")
    args = parser.parse_args()
    try:
        source,dest = connect(args.producer),connect(args.destination)
        if args.action in ("plan","create"):
            old = connect(args.rebuild) if args.rebuild else None
            rows = None
            if args.selection:
                rows = [(bytes.fromhex(eid),list(map(_change,changes)),bytes.fromhex(result))
                        for eid,changes,result in json.loads(args.selection.read_bytes())]
            if args.action=="plan":
                result = plan(source,dest,rows,old=old)
            else:
                result = create(source,dest,args.approval,rows,old=old).status()
        else:
            replay = Replay(source,dest)
            if args.action=="status":
                result = replay.status()
            else:
                if args.plan!=replay.digest.hex():
                    raise Isolated("wrong plan")
                result = replay.step(retire=bytes.fromhex(args.retire) if args.retire else None)
        print(json.dumps(result,sort_keys=True))
    except Exception as exc:
        error = dict(error=type(exc).__name__)
        if isinstance(exc,Unresolved):
            error["request_hex"] = exc.ticket.id.hex()
        print(json.dumps(error),file=sys.stderr)
        return 2
    return 0


if __name__=="__main__":
    raise SystemExit(main())
