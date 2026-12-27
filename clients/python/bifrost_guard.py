"""Guard P16/P17 operations without changing the server protocol or replaying writes."""
from contextlib import closing
from dataclasses import dataclass

from bifrost_business import ConditionFailed, OperationConflict
from bifrost_control import marker
from bifrost_dataset import InFlight, Isolated, SQLiteSite
from bifrost_inbox import Inbox, Retired, decode, match, check_attempt
from bifrost_outbox import Delivery, Outbox
from bifrost_queue import Lease, LostLease, Queue
from bifrost_relay import Worker


class Guard:
    def __init__(self, control, index, generation):
        self.control, self.index, self.generation = control, index, generation
        self.site = control.sites[index]

    def expected(self):
        state, _ = self.control.current()
        if state["mode"] != "active" or state["generation"] != self.generation:
            raise Isolated("worker generation expired")
        if any(side["pending"] for side in state["sides"]):
            raise InFlight("pending write")
        side = state["sides"][self.index]
        return marker(side["stamp"]), side["at"]

    def prepare(self, label, key, record=b""):
        before, views = self.control.check(self.generation)
        view = views[self.index]
        new = view.stamp.advance()
        pending = dict(after=new.encode().hex(), label=label.hex(), key=key.hex(), record=record.hex())
        with self.control.log.edit() as state:
            if state != before:
                raise InFlight("concurrent proposal")
            state["sides"][self.index]["pending"] = pending
            state["event"] = ["prepare", self.index]
        return view, new, pending

    def finish(self, pending, applied):
        settle(self.control, self.index, pending, applied, self.generation)


def settle(control, index, pending, applied, generation):
    state, _ = control.current()
    side = state["sides"][index]
    if (state["mode"] != "active" or generation != state["generation"]
            or side["pending"] != pending or not pending):
        raise InFlight("check recovery history")
    confirmed = pending["after"] if applied else side["stamp"]
    control.sites[index].read().require(marker(confirmed), side["at"])
    with control.log.edit() as now:
        if now != state:
            raise InFlight("concurrent recovery")
        now["sides"][index].update(stamp=confirmed, pending=None)
        now["event"] = ["settled", index, applied, pending]


class BoundClient(Guard):
    """Always include the marker in the same read snapshot or APPLYV write set."""

    @property
    def transport(self):
        return self.site.queue.client

    def read(self, command, *args):
        expected = self.expected()
        if command == "BR.SLOTSCAN":
            self.site.read().require(*expected)
            page = self.transport.read(command, *args)
            self.site.read().require(*expected)
            return page
        if command not in ("BR.GETV", "BR.MGETV") or not args:
            raise ValueError("guarded reads require GETV, MGETV or SLOTSCAN")
        rows = self.transport.read("BR.MGETV", *args, self.site.key)
        self.site.decode(rows[-1]).require(*expected)
        return rows[0] if command == "BR.GETV" else rows[:-1]

    def applyv(self, *terms, label=b""):
        if (not 1 <= len(terms) <= 11 or any(k == self.site.key or not k.startswith(self.site.queue.prefix)
                                            for k, *_ in terms)):
            raise ValueError("1..11 actions inside one guarded queue required")
        first = terms[0]
        data = first[-1] if label.startswith((b"inbox:", b"retire:", b"relay:")) else b""
        if label.startswith(b"complete:"):
            data = next(t[-1] for t in terms if t[0].startswith(self.site.queue.prefix+b"op:"))
        view, new, pending = self.prepare(label, first[0], data)
        groups = (*terms, self.site.term(view, new))

        def bind(ticket):
            with self.control.log.edit() as state:
                side = state["sides"][self.index]
                if (state["mode"] != "active" or state["generation"] != self.generation
                        or side["pending"] != pending):
                    raise InFlight("admission revoked before send")
                pending.update(request=ticket.id.hex(), keys=[t[0].hex() for t in groups])
                side["pending"] = pending
                state["event"] = ["ticket", self.index]

        answer = self.transport.applyv(*groups, label=label, before_send=bind)
        self.finish(pending, answer.applied)
        return answer

    apply = applyv

    def resolve(self, request_id, *, refresh=False):
        self.site.read().require(*self.expected())
        answer = self.transport.resolve(request_id, refresh=refresh)
        if answer.applied and answer.ticket.label.startswith((b"delivery:", b"claim:", b"renew:")):
            # A rotation may leave the old owner bytes in an otherwise live lease.
            for row in self.control.log.history():
                event = row["event"]
                if (row["generation"] == self.generation and event[:3] == ["settled", self.index, True]
                        and event[3]["label"] == answer.ticket.label.hex()
                        and event[3]["key"] == answer.ticket.key.hex()):
                    break
            else:
                raise LostLease(answer.ticket.key)
        return answer


class LocalInbox(Guard):
    def __init__(self, control, generation):
        super().__init__(control, 1, generation)
        self.inbox = self.site.inbox
        self.destination = self.inbox.destination

    def lookup(self, key):
        expected = self.expected()
        with closing(self.inbox._connect()) as db:
            db.execute("BEGIN")
            self.site._read(db).require(*expected)
            return self.inbox._lookup(db, key)

    def retired(self, intent, attempt):
        expected = self.expected()
        with closing(self.inbox._connect()) as db:
            db.execute("BEGIN")
            self.site._read(db).require(*expected)
            row = db.execute("SELECT record FROM relay_retired WHERE ns=? AND k=? AND attempt=?",
                             (self.inbox.namespace, intent.key.encode(), check_attempt(attempt))).fetchone()
            return row is not None and match(intent, decode(row[0], intent.key)) is not None

    def events(self, *args):
        expected = self.expected()
        self.site.read().require(*expected)
        yield from self.inbox.events(*args)
        self.site.read().require(*expected)

    def _write(self, intent, attempt, retire):
        check_attempt(attempt)
        existing = match(intent, self.lookup(intent.key))
        if existing:
            return existing
        label = (b"retire:" if retire else b"inbox:")+attempt
        view, new, pending = self.prepare(label, intent.key.encode(), intent.encode())
        try:
            with closing(self.inbox._connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                existing = match(intent, self.inbox._lookup(db, intent.key))
                if existing is None:
                    self.site.update(db, view, new)
                    result = self.inbox._inside(db, intent, attempt, retire)
        except (Retired, ConditionFailed, OperationConflict):
            self.finish(pending, False)
            raise
        self.finish(pending, existing is None)
        return existing if existing is not None else result

    def consume(self, intent, attempt):
        return self._write(intent, attempt, False)

    def retire(self, intent, attempt):
        return self._write(intent, attempt, True)


@dataclass(frozen=True)
class BoundLease(Lease):
    generation: int


@dataclass(frozen=True)
class BoundDelivery(Delivery):
    generation: int


class BoundOutbox(Outbox):
    def _handle(self, *args):
        h = super()._handle(*args)
        return BoundDelivery(**vars(h), generation=self.client.generation)

    def _owned(self, delivery):
        if not isinstance(delivery, BoundDelivery) or delivery.generation != self.client.generation:
            raise LostLease(delivery.event_id)
        return super()._owned(delivery)

    def ack(self, *args, **kwargs):
        raise Isolated("guarded events require verified target evidence")


class BoundQueue(Queue):
    def __init__(self, client, name):
        super().__init__(client, name)
        # Keep the selected namespace, including server-protected P20 queues.
        self.prefix = client.site.queue.prefix

    def _handle(self, *args):
        h = super()._handle(*args)
        return BoundLease(**vars(h), generation=self.client.generation)

    def _owned(self, lease):
        if not isinstance(lease, BoundLease) or lease.generation != self.client.generation:
            raise LostLease(lease.job)
        return super()._owned(lease)

    @property
    def outbox(self):
        return BoundOutbox(self)


class Relay(Worker):
    """Use queue and box from this worker, never raw queue handles."""

    def __init__(self, control):
        generation = control.check()[0]["generation"]
        self.control, self.generation = control, generation
        src, dst = control.sites
        queue = BoundQueue(BoundClient(control, 0, generation), src.queue.name)
        if isinstance(dst, SQLiteSite):
            inbox = LocalInbox(control, generation)
        else:
            inbox = Inbox(BoundQueue(BoundClient(control, 1, generation), dst.queue.name))
        super().__init__(queue, inbox, source=control.source, consumer=control.consumer)

    def deliver(self, event_id, ms, *, changes=(), result=b""):
        changes = tuple(changes)
        if len(changes) > 9:
            raise ValueError("the guarded target permits nine business actions")
        return super().deliver(event_id, ms, changes=changes, result=result)

    def process(self, delivery, *, changes=(), result=b""):
        changes = tuple(changes)
        if len(changes) > 9:
            raise ValueError("the guarded target permits nine business actions")
        return super().process(delivery, changes=changes, result=result)
