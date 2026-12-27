"""Prove the observer issues no business writes, even when lookup also fails."""
from contextlib import redirect_stdout
from io import StringIO
import json

from diagnostics import diagnose
from p14_client import Unresolved, fails
from bifrost import Ticket
from module import Client, valkey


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
    print("P24 read-only failure evidence, stats and secondary diagnostic failure passed")
