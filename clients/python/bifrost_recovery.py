"""Query-only diagnosis and explicit local settlement. No business command reconstruction."""
from dataclasses import dataclass
from typing import Literal

from bifrost import Client, ProtocolError, ServerError, Ticket, Unresolved
from bifrost_dataset import InFlight, Isolated
from bifrost_guard import settle


@dataclass(frozen=True)
class Diagnosis:
    outcome: Literal["clear", "committed", "conflict", "pending", "isolated"]
    tip: str
    index: int | None = None
    receipt: str = ""


def _receipt(site, pending):
    if "request" not in pending:
        return "unavailable"
    ticket = Ticket(bytes.fromhex(pending["request"]), bytes.fromhex(pending["key"]),
                    b"BR.APPLYV", bytes.fromhex(pending["label"]))
    try:
        answer = site.queue.client._request((b"BR.RESULT", ticket.key, ticket.id, b"WITHSTATUS"))
    except (OSError, ProtocolError, ServerError) as exc:
        raise InFlight("receipt unavailable") from exc
    if answer == [b"MISSING", None]:
        return "missing"
    if (not isinstance(answer, list) or len(answer) != 2 or answer[0] != b"COMMITTED"
            or not isinstance(answer[1], list) or len(answer[1]) != 2):
        raise Isolated("malformed receipt")
    applied, versions = answer[1]
    try:
        Client._versions(ticket, applied, versions, len(pending["keys"]))
    except Unresolved as exc:
        raise Isolated("invalid receipt") from exc
    if applied and [v[102:-8].decode("ascii") for v in versions] != pending["keys"]:
        raise Isolated("unexpected receipt keys")
    return "applied" if applied else "conflict"


def inspect(control):
    """Compare the original receipt and both actual stamps. No journal updates."""
    state, tip = control.current()
    if state["mode"] != "active":
        return Diagnosis("isolated", tip, receipt=state["mode"])
    result = Diagnosis("clear", tip)
    for i, (site, side) in enumerate(zip(control.sites, state["sides"])):
        view = site.read()
        pending = side["pending"]
        if view.location != side["at"] or view.stamp is None:
            return Diagnosis("isolated", tip, i, "storage changed")
        raw = view.stamp.encode().hex()
        if raw not in control._choices(side):
            return Diagnosis("isolated", tip, i, "progress changed")
        if pending:
            receipt = _receipt(site, pending)
            advanced = raw == pending["after"]
            if (advanced and receipt == "conflict") or (not advanced and receipt == "applied"):
                return Diagnosis("isolated", tip, i, "contradictory evidence")
            if advanced:
                outcome = "committed"
            elif receipt == "conflict":
                outcome = "conflict"
            else:
                outcome = "pending"
            result = Diagnosis(outcome, tip, i, receipt)
    if control.current()[1] != tip:
        raise InFlight("diagnosis changed")
    return result


def resolve(control, diagnosis):
    """Record a proved outcome in the independent ledger. Never resend or erase tickets."""
    state, tip = control.current()
    if tip != diagnosis.tip or inspect(control) != diagnosis:
        raise InFlight("stale diagnosis")
    if diagnosis.outcome == "clear":
        return
    if diagnosis.outcome not in ("committed", "conflict"):
        raise Isolated("cannot settle without a definitive result")
    side = diagnosis.index
    settle(control, side, state["sides"][side]["pending"],
           diagnosis.outcome == "committed", state["generation"])
