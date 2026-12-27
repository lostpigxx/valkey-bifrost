"""Independent durable facts. Never derive a historical credit from a current balance."""
from hashlib import sha256
from pathlib import Path
import os

from bifrost_business import decode as completion
from bifrost_control import pack
from bifrost_dataset import Isolated, SQLiteSite
from bifrost_inbox import Inbox, decode, match
from bifrost_relay import Attempt, Worker


def _reader(control):
    src, dst = control.sites
    target = dst.inbox if isinstance(dst, SQLiteSite) else Inbox(dst.queue)
    return Worker(src.queue, target, source=control.source, consumer=control.consumer)


class Evidence:
    """Reconstruct committed business facts from actual completed transitions."""

    def __init__(self, control):
        self.control = control
        self.worker = _reader(control)
        self.state, self.tip = control.current()
        self.completions = {}
        self.attempts = {}
        self.accepted = {}
        self.fences = {}
        self.confirmed = set()
        for row in control.log.history():
            control._route(row)
            event = row["event"]
            if event[0] in ("settled", "fenced") and event[2]:
                self._include(event[1], event[3])
        if self.tip != control.current()[1]:
            raise Isolated("authority changed during evidence scan")

    def _include(self, index, operation):
        label = bytes.fromhex(operation["label"])
        raw = bytes.fromhex(operation["record"])
        if label.startswith(b"complete:") and index == 0:
            op = label[len(b"complete:"):]
            record = completion(op, raw)
            if self.completions.setdefault(op, record) != record:
                raise Isolated("conflicting completions")
        elif label.startswith(b"relay:") and index == 0:
            intent = decode(raw[17:-4])
            eid = intent.key.event_id
            attempt = Attempt.parse(raw, self.worker.key(eid))
            if label != b"relay:"+attempt.phase+attempt.nonce or eid in self.confirmed:
                raise Isolated("inconsistent dispatch")
            if eid in self.attempts:
                match(intent, self.attempts[eid].intent)
            if attempt.phase == b"D":
                if self.accepted.get(eid) != intent:
                    raise Isolated("acknowledgement without independent receipt")
                self.confirmed.add(eid)
            if attempt.phase == b"R" and self.fences.get((eid, attempt.nonce)) != intent:
                raise Isolated("permission without fence")
            self.attempts[eid] = attempt
        elif index == 1:
            intent = decode(raw)
            eid = intent.key.event_id
            a = self.attempts.get(eid)
            if not a or a.intent != intent or a.phase != b"S" or label[-16:] != a.nonce:
                raise Isolated("unexpected target operation")
            if label == b"inbox:"+a.nonce and (eid, a.nonce) not in self.fences:
                match(intent, self.accepted.setdefault(eid, intent))
            elif label == b"retire:"+a.nonce and eid not in self.accepted:
                match(intent, self.fences.setdefault((eid, a.nonce), intent))
            else:
                raise Isolated("inconsistent consumption and retirement")

    def _current_bytes(self):
        # A caller may hold this snapshot across subsequent transactions.
        # Re-read the complete chain, including rows preceding an intact tip.
        data = self.encode()
        if Evidence(self.control).encode() != data:
            raise Isolated("stale evidence snapshot")
        return data

    def export(self, path):
        """Exclusive creation. A truncated or older copy cannot authorize a rotation."""
        data = self._current_bytes()
        with Path(path).open("xb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())

    def encode(self):
        from bifrost_business import encode
        body = pack(dict(format="E18", route=self.state["route"], tip=self.tip,
                         generation=self.state["generation"], sides=self.state["sides"],
                         completed=[encode(v).hex() for k, v in sorted(self.completions.items())],
                         attempts=[v.encode().hex() for k, v in sorted(self.attempts.items())],
                         accepted=[v.encode().hex() for k, v in sorted(self.accepted.items())],
                         acknowledged=sorted(e.hex() for e in self.confirmed),
                         fences=[[n.hex(), v.encode().hex()] for (_, n), v in sorted(self.fences.items())]))
        return body+b"\n"+sha256(body).hexdigest().encode()+b"\n"

    def verify(self, path):
        if Path(path).read_bytes() != self._current_bytes():
            raise Isolated("evidence differs from independent history")

    def audit(self):
        """Read-only across the three stores. Stop traffic for a complete inventory."""
        w = self.worker
        report = w.reconcile(self.accepted.values())
        for op, expected in self.completions.items():
            actual = w.queue.lookup(op)
            if actual != expected:
                if not expected.events:
                    raise Isolated("lost source operation")
                for i in range(len(expected.events)):
                    eid = w.box.event_id(op, i)
                    if actual is not None:
                        report[eid] = "source_conflict"
                    else:
                        report.setdefault(eid, "missing_source")
        for eid, a in self.attempts.items():
            if w.attempt(eid) != a:
                status = report.get(eid)
                if status not in {"missing_target", "orphan_target", "untracked_target", "lost_both",
                                  "source_conflict"}:
                    report[eid] = "missing_dispatch"
        for (eid, nonce), intent in self.fences.items():
            if not w.inbox.retired(intent, nonce):
                report[eid] = "missing_fence"
        if self.tip != self.control.current()[1]:
            raise Isolated("authority changed during audit")
        return report

    def require_consistent(self):
        """Final check after both sides have been fenced, before any admission."""
        report = self.audit()
        expected = {self.worker.box.event_id(op, i) for op, record in self.completions.items()
                    for i in range(len(record.events))}
        if set(report) != expected:
            raise Isolated("unexpected event inventory")
        for eid, status in report.items():
            attempt = self.attempts.get(eid)
            if eid in self.confirmed:
                wanted = "delivered"
            elif eid in self.accepted:
                wanted = "confirmable"
            elif attempt is None:
                wanted = "new"
            elif attempt.phase == b"R":
                wanted = "retired"
            else:
                wanted = "pending"
            if status != wanted:
                raise Isolated((eid, wanted, status))
        for op, expected_record in self.completions.items():
            audited = self.worker.queue.audit(op)
            if not audited or audited[0] != expected_record:
                raise Isolated("source completion changed")
        return report
