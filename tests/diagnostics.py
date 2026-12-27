"""Failure-only, read-only diagnostics for local control and multicast tests."""
from contextlib import contextmanager
import json


def describe(value):
    if isinstance(value, bytes):
        return {"hex":value.hex()}
    return repr(value)


@contextmanager
def diagnose(peer, phase, stage, *requests):
    """Supply original (key, ID) pairs. Never reconstruct a command on failure."""
    try:
        yield
    except Exception as error:
        report = dict(phase=phase, stage=stage, error=repr(error), requests=[])
        ticket = getattr(error,"ticket",None)
        if ticket is not None:
            requests = (*requests,(ticket.key,ticket.id))
            report["reason"] = repr(getattr(error,"reason",None))
            report["operation"] = ticket.label
        for key,rid in requests:
            item = dict(id=rid.decode("ascii","backslashreplace"))
            try:
                item["reply"] = peer("BR.RESULT",key,rid,"WITHSTATUS")
            except Exception as problem:
                item["lookup_error"] = repr(problem)
            report["requests"].append(item)
        try:
            fields = peer.stats()
            report["observer_totals"] = {k:v for k,v in fields.items()
                if k.startswith(("bifrost_lock_", "bifrost_commit_", "bifrost_rollback_",
                                 "bifrost_read_lock_"))}
        except Exception as problem:
            report["stats_error"] = repr(problem)
        print("Failure evidence", json.dumps(report, default=describe, sort_keys=True), flush=True)
        raise
