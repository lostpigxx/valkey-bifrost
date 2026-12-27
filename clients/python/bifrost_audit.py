"""Read-only reconciliation of every historical route in a dedicated stream."""
from contextlib import closing
from hashlib import sha256

from bifrost_business import plan, ConditionFailed
from bifrost_control import pack
from bifrost_dataset import Isolated, InFlight, SQLiteSite
from bifrost_dynamic import Dynamic, _identity
from bifrost_evidence import Evidence
from bifrost_inbox import scan


def balances(control, facts):
    """Reconstruct the target namespace in committed credit order, including binary values."""
    return _balances(control.sites[1], facts.accepted.values())


def _balances(site, records):
    expected = {}
    for intent in records:
        keys = [change.name for change in intent.changes]
        try:
            updates = plan(intent.changes, keys, [(expected.get(k), None) for k in keys])
        except ConditionFailed as exc:
            raise Isolated("impossible consumption order") from exc
        for k, _, kind, *args in updates:
            if kind != "CHECK":
                expected[k] = str(args[0]).encode() if kind == "KEEP" else args[0]
    if isinstance(site, SQLiteSite):
        inbox = site.inbox
        with closing(inbox._connect()) as db:
            actual = dict(db.execute("SELECT k,value FROM relay_data WHERE ns=?", (inbox.namespace,)))
    else:
        q = site.queue
        keys = set(scan(q.client, q.prefix+b"data:", 32))
        if keys != {q.business_key(k) for k in expected}:
            raise Isolated("different business keys")
        actual = {k: q.client.read("BR.GETV", q.business_key(k))[0] for k in expected}
    if actual != expected:
        raise Isolated("credits disagree with receipts")
    return {k.hex(): v.hex() for k, v in expected.items()}


def check(producer, controls):
    """Supply exactly the activated routes, including draining and exited datasets."""
    controls = tuple(controls)
    all_routes = (producer, *controls)
    tips = [c.current()[1] for c in all_routes]
    stream = Dynamic(producer)
    data = stream._current()
    chain, events, source = data
    peers = {_identity(c)[4]: c for c in controls}
    if len(peers) != len(controls) or set(peers) != set(chain.identities):
        raise Isolated("expected all historical subscription datasets exactly once")
    source.require_consistent()
    inventory, members, used = {}, {}, {}
    for dataset, c in peers.items():
        if _identity(c) != chain.identities[dataset]:
            raise Isolated("wrong historical identity")
        proof = Evidence(c)
        inventory[dataset] = proof.require_consistent()
        used[dataset] = set()
        members[dataset] = dict(identity=chain.identities[dataset], status=stream.status(c),
                                balances=balances(c, proof), credited=len(proof.accepted))
    history = []
    for op, number in events.items():
        for index in range(len(source.completions[op].events)):
            eid = stream.queue.outbox.event_id(op, index)
            view = stream._view(eid, data)
            original = {row[4]: peers[row[4]] for row in view._members.values()}
            report, status, _ = view._proof(eid, original.values())
            progress = {}
            for dataset, c in original.items():
                state = progress[dataset] = report[c.consumer]
                projection = view.subscribe(c)._projection(eid)[1]
                if state != "unstarted":
                    used[dataset].add(projection)
                if members[dataset]["status"] == "exited" and state != "delivered":
                    raise Isolated("exited with missing deliveries")
            history.append(dict(event=eid.hex(), version=number, status=status, members=progress))
    if any(set(rows) != used[key] for key, rows in inventory.items()):
        raise Isolated("foreign projection")
    for c, tip in zip(all_routes, tips):
        c.check()
        if c.current()[1] != tip:
            raise InFlight("unstable reconciliation")
    report = dict(producer=chain.producer, version=stream.version, head=chain.head.hex(),
                  members=members, history=history, frontier=dict(zip([chain.producer[4], *peers], tips)))
    return dict(report, digest=sha256(pack(report)).hexdigest())
