"""Race real publication and removal plans; check all sixteen keys in each snapshot."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
from random import Random
import sqlite3

from diagnostics import diagnose
from p4_history import Event, exercise, legal
from p18_guard import intercept
from p20_commands import apply, rid, Stamp
from p21_stream import routes, fixture, Raw, Control, inspect, resolve
from bifrost import Client, Ticket
from bifrost_business import Event as Publication, decode
from bifrost_dynamic import Dynamic
from bifrost_p20 import ProtectedQueue

JOB = b"pay\x00\xff"
ITEM = Publication(b"paid", JOB)
HEAD, MARK = b"head24", b"dataset18"
INITIAL = (None, frozenset())
ACTIONS = ("publish", "remove")
READS = ("snapshot", "values")


def step(state, op):
    winner, seen = state
    if op in READS:
        return state, winner
    if op.startswith("read-"):
        command = op.removeprefix("read-")
        return state, int(winner == command) if command in seen else None
    assert op.removeprefix("late-") in ACTIONS
    # All four IDs start from the same marker. The first commit invalidates
    # the other three, but a duplicate of that ID retains its original result.
    winner = winner or op
    return (winner, seen | {op}), int(winner == op)


def fixtures():
    first = Event(0, 2, "publish", 1)
    assert legal(INITIAL, [first, Event(1, 3, "read-publish", None)], step)
    for op, value in (("remove", 1), ("late-publish", 1), ("late-remove", 1),
                      ("publish", 0), ("snapshot", "mixed"), ("values", None),
                      ("snapshot", "remove"), ("read-publish", None), ("read-remove", 0)):
        assert not legal(INITIAL, [first, Event(3, 4, op, value)], step)
    assert not legal(INITIAL, [first, Event(1, 3, "remove", 1)], step)
    assert not legal(INITIAL, [Event(0, 1, "remove", 1), Event(2, 3, "late-publish", 1)], step)


def terms(frame, prefix):
    assert frame[0] == b"BR.APPLYV" and frame[-2] == b"ID"
    plan = {}
    pos = 2
    for _ in range(int(frame[1])):
        key, token, verb = frame[pos:pos+3]
        assert key.startswith(prefix) and verb in (b"SET", b"CHECK", b"DEL")
        suffix = key[len(prefix):]
        assert suffix not in plan
        value = frame[pos+3] if verb == b"SET" else None
        plan[suffix] = (token, verb, value)
        pos += 3 + int(value is not None)
    assert pos == len(frame)-2 and list(plan)[-1] == MARK
    return plan


def capture(root, peers, prepare=None):
    p, a, b = routes(root, [], peers=peers, external=False, queue_type=ProtectedQueue)
    stream = Dynamic.enroll(p, [a, b])
    q = stream.queue
    assert q.enqueue(JOB, b"payload")
    lease = q.claim(JOB, 600000)
    remove = prepare(p, a) if prepare else lambda c: Dynamic(c).remove(a)
    # A single real authority excludes competing admissions. Fork its offline
    # SQLite fixture before *either* send to reach the lower protocol boundary.
    path = root/"fork"
    with closing(sqlite3.connect(p.log.path)) as src, closing(sqlite3.connect(path)) as dst:
        src.backup(dst)
    fork = Control(path, *[s.queue for s in p.sites], source=p.source, consumer=p.consumer)
    assert fork.current() == p.current()
    frames = {
        "publish": intercept(p.sites[0], lambda: stream.complete(
            lease, operation_id=JOB, events=[ITEM], result=b"done")),
        "remove": intercept(fork.sites[0], lambda: remove(fork)),
    }
    plans = {op: terms(frame, q.prefix) for op, frame in frames.items()}
    publish, remove = plans.values()
    assert len(publish) == 10 and len(remove) == 8
    assert publish.keys() & remove.keys() == {HEAD, MARK}
    assert publish[HEAD][1] == b"CHECK" and remove[HEAD][1] == b"SET"
    assert publish[MARK][2] != remove[MARK][2]
    saved = decode(JOB, publish[q._operation_key(JOB)[len(q.prefix):]][2])
    assert saved.membership[:8] == (1).to_bytes(8, "big") and saved.events == (ITEM,)
    assert publish[q.outbox.event_id(JOB, 0)[len(q.prefix):]][2] == b"pending"
    version = b"\0p24:v:"+(2).to_bytes(8, "big")
    assert remove[q._operation_key(version)[len(q.prefix):]][1] == b"SET"
    keys = list(publish | remove)
    rows = peers[0]("BR.MGETV", *(q.prefix+k for k in keys))
    before = dict(zip(keys, rows, strict=True))
    assert before[HEAD][0] == saved.membership
    assert remove[HEAD][2][:8] == (2).to_bytes(8, "big")
    controls = dict(publish=p, remove=fork)
    for op, plan in plans.items():
        pending = controls[op].current()[0]["sides"][0]["pending"]
        assert pending["request"] == frames[op][-1].hex()
        assert pending["keys"] == [(q.prefix+k).hex() for k in plan]
        assert all(before[k][1] == t[0] for k, t in plan.items())
        assert inspect(controls[op]).outcome == "pending"
    return q.prefix, frames, plans, before, controls


def delayed_prepare(root, peers, action):
    """A paused publisher obtains the *new* DS18. Only head24 can reject it."""
    options = dict(tag=action.encode(), queue_type=ProtectedQueue, external=False)
    p, a, b = routes(root, [], peers=peers, **options)
    stream = Dynamic.enroll(p, [a] if action == "add" else [a, b])
    q = stream.queue
    assert q.enqueue(JOB, b"payload")
    lease = q.claim(JOB, 600000)
    other, retire, extra = routes(root, [], peers=peers[::-1], provision=False, **options)
    bound = q.client.applyv

    def pause(*groups, **kw):
        current = Dynamic(other)
        updated = current.add(extra) if action == "add" else current.remove(retire)
        assert updated.version == 2
        return bound(*groups, **kw)

    q.client.applyv = pause
    try:
        frame = intercept(p.sites[0], lambda: stream.complete(lease, operation_id=JOB, events=[ITEM]))
    finally:
        q.client.applyv = bound
    plan = terms(frame, q.prefix)
    keys = [q.prefix+k for k in plan]
    before = peers[1]("BR.MGETV", *keys)
    assert [k for k, (_, v) in zip(plan, before, strict=True) if plan[k][0] != v] == [HEAD]
    assert peers[0](*frame) == [0, []]
    assert peers[1]("BR.RESULT", frame[2], frame[-1]) == [0, []]
    assert peers[1]("BR.MGETV", *keys) == before
    report = inspect(p)
    assert report.outcome == "conflict"
    resolve(p, report)
    assert Dynamic(p).queue.lookup(JOB) is None
    print("P24 stale head alone rejected after", action, "current DS18 and business data unchanged")


def instantiate(raw, index, plans, template):
    """Reuse command shapes and immutable payload bytes, never another key's V1."""
    prefix = f"{{bfq20:24{index:06x}}}:".encode()
    keys = [prefix+k for k in template]
    empty = dict(zip(template, raw("BR.MGETV", *keys), strict=True))
    assert all(value is None for value, _ in empty.values())
    stamp = Stamp.fresh()
    def initialize(stage, cmd):
        with diagnose(raw, "membership", f"init/{index}/{stage}", (cmd[2], cmd[-1])):
            reply = raw(*cmd)
            assert isinstance(reply, list) and reply[0] == 1 and len(reply[1]) == cmd[1], reply
            return reply[1]

    token, = initialize("marker", apply((prefix+MARK, empty[MARK][1], "SET", stamp.encode())))
    init = []
    for k, (value, _) in template.items():
        if value is not None and k != MARK:
            put = ("PX", 600000, value) if k.startswith(b"lease:") else ("SET", value)
            init.append((prefix+k, empty[k][1], *put))
    stamp = stamp.advance()
    initialize("template", apply(*init, (prefix+MARK, token, "SET", stamp.encode())))
    before = dict(zip(template, raw("BR.MGETV", *keys), strict=True))
    assert all(value == (stamp.encode() if k == MARK else template[k][0])
               for k, (value, _) in before.items())
    frames = {}
    for op, plan in plans.items():
        groups = []
        for k, (_, verb, value) in plan.items():
            if k == MARK:
                value = stamp.advance().encode()
            args = () if value is None else (value,)
            groups.append((prefix+k, before[k][1], verb, *args))
        frames[op] = apply(*groups)
    return prefix, frames, before


def check(calls, prefix, frames, plans, before, index):
    replies = {}
    for call in calls:
        if call.op in READS or call.reply is None:
            continue
        op = call.op.removeprefix("read-")
        assert isinstance(call.reply, list) and len(call.reply) == 2, (index, call.op, call.reply)
        applied, versions = call.reply
        cmd = frames[op]
        ticket = Ticket(cmd[-1], cmd[2], b"BR.APPLYV", b"")
        Client._versions(ticket, applied, versions, int(cmd[1]))
        assert replies.setdefault(op, call.reply) == call.reply
    assert replies.keys() == frames.keys()
    winners = [op for op, (ok, _) in replies.items() if ok]
    assert len(winners) == 1 and winners[0] in ACTIONS, (index, winners)
    winner, = winners
    # Construct the exact post-image from the transaction, independently of
    # snapshot replies. CHECK and all keys exclusive to the loser must be unchanged.
    after = before.copy()
    for (k, (_, verb, value)), token in zip(plans[winner].items(), replies[winner][1], strict=True):
        assert token[102:-8] == (prefix+k).hex().encode()
        if verb == b"CHECK":
            assert token == before[k][1]
        else:
            assert token != before[k][1]
            after[k] = [frames[winner][-3] if k == MARK else value, token]
    states = {None: list(before.values()), winner: list(after.values())}
    expected = {"snapshot": states, "values": {s: [v for v, _ in rows] for s, rows in states.items()}}
    timeline = []
    for call in calls:
        op, value = call.op, call.reply
        if op in READS:
            value = next((s for s, rows in expected[op].items() if value == rows), "mixed")
        elif value is not None:
            value = value[0]
        timeline.append(call._replace(reply=value))
    assert len(timeline) == 20 and legal(INITIAL, timeline, step), (index, sorted(timeline))
    return winner


def histories(root, ports, rounds=4096, *, prepare=None, seed=2424):
    fixtures()
    rng = Random(seed)
    totals = dict.fromkeys(ACTIONS, 0)
    with ExitStack() as stack, ThreadPoolExecutor(4) as pool:
        peers = [stack.enter_context(Raw(ports[i % len(ports)])) for i in range(4)]
        for action in ("add", "remove"):
            delayed_prepare(root, peers, action)
        prefix, frames, plans, template, controls = capture(root, peers, prepare)
        before = template
        for i in range(rounds):
            if i:
                prefix, frames, before = instantiate(peers[0], i, plans, template)
            for op in ACTIONS:
                frames["late-"+op] = (*frames[op][:-1], rid())
            keys = [prefix+k for k in before]
            commands = dict(frames, snapshot=("BR.MGETV", *keys), values=("BR.MGET", *keys))
            for op in ACTIONS:
                commands["read-"+op] = ("BR.RESULT", frames[op][2], frames[op][-1])
            schedule = [*ACTIONS, *ACTIONS, "read-publish", "read-remove", *READS]
            rng.shuffle(schedule)
            tail = ("late-publish", "late-remove", "read-publish", "read-remove", *READS)
            requests = [(cmd[2], cmd[-1]) for cmd in frames.values()]
            with diagnose(peers[0], "P25" if prepare else "P24", f"history/{i}", *requests):
                calls = exercise(peers, pool, commands, schedule, tail)
                winner = check(calls, prefix, frames, plans, before, i)
            if not i:
                report = inspect(controls[winner])
                assert report.outcome == "committed" and report.receipt == "applied"
                resolve(controls[winner], report)
                stream = Dynamic(controls[winner])
                assert stream.version == (1 if winner == "publish" else 2)
                if prepare:
                    assert bool(stream._chain.decisions) == (winner == "remove")
                loser = next(op for op in ACTIONS if winner != op)
                assert inspect(controls[loser]).outcome == "isolated"
            totals[winner] += 1
            if i % 512 == 511:
                print("P25 histories" if prepare else "P24 histories", i+1, totals, flush=True)
    assert all(totals.values())
    print("P25" if prepare else "P24", "seed", seed, "histories", rounds,
          "events", rounds*20, "linearizable", totals)


if __name__ == "__main__":
    fixture(histories, memory=False)
