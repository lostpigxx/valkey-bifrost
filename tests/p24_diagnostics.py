"""Prove the observer issues no business writes, even when lookup also fails."""
from contextlib import redirect_stdout
from io import StringIO
import json

from diagnostics import diagnose
from p14_client import Unresolved, fails
from bifrost import Ticket
from module import Client, valkey
from receipts import token


def check(peer):
    ticket = Ticket(b"1:test",b"key",b"BR.APPLYV",b"complete:test")
    original = Unresolved(ticket, OSError("reply lost"))
    def interrupted():
        with diagnose(peer,"P24","complete"):
            raise original
    log = StringIO()
    with redirect_stdout(log):
        assert fails(Unresolved,interrupted) is original
    record=json.loads(log.getvalue().removeprefix("Failure evidence "))
    assert record["requests"][0]["id"]=="1:test" and record["stage"]=="complete"
    return record


def check_timeout(peer):
    # A gate timeout carries no SDK ticket. The captured frame still gives
    # the observer enough information to look up the original request.
    rid, key = token(), b"original"
    assert peer("BR.INCRBY", key, 1, "ID", rid) == 1
    timeout = TimeoutError("gate not reached")
    def missed_gate():
        with diagnose(peer, "P24", "one_pc/final", (key, rid)):
            raise timeout
    log = StringIO()
    with redirect_stdout(log):
        assert fails(TimeoutError, missed_gate) is timeout
    record = json.loads(log.getvalue().removeprefix("Failure evidence "))
    assert record["requests"] == [{"id": rid.decode("ascii", "backslashreplace"),
                                   "reply": [{"hex": b"COMMITTED".hex()}, 1]}]
    assert peer("BR.GET", key) == b"1"


if __name__=="__main__":
    class Broken:
        def __call__(self, *parts):
            self.command=parts
            raise ConnectionError("unavailable")

    broken=Broken()
    assert "lookup_error" in check(broken)["requests"][0]
    assert broken.command==("BR.RESULT",b"key",b"1:test","WITHSTATUS")
    with valkey("backend=memory") as port,Client(port) as raw:
        evidence=check(raw)
        assert "bifrost_lock_conflicts" in evidence["observer_totals"]
        assert "reply" in evidence["requests"][0] and raw("BR.GET","key") is None
        check_timeout(raw)
    print("P24 read-only failure evidence, stats and secondary diagnostic failure passed")
