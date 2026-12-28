"""Separate the actual write, observable receipt, durable proof, and current business value."""
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from contextlib import closing
from shutil import copyfile

from module import Client as Raw, valkey
from p14_client import Client, fails, Unresolved
from sdk_session import Session
from stack import tikv, wait

K = b"{demo}evidence"


@dataclass
class Request:
    command: str
    before: int
    proposed: int
    applied: bool | None
    receipt: bool
    proven: bool
    withheld: bool = False

    def effect(self):
        return self.proposed if self.applied else self.before

    def outcome(self):
        if self.withheld:
            return "not_executed"
        if self.applied is None or not (self.receipt or self.proven):
            return "unknown"
        return "committed" if self.applied else "conflict"


def negative(folder):
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
        path = folder/"journal"
        c = Session(path, peer)
        assert peer("BR.SET", K, 10) == "OK"
        with closing(c._db()) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            send = c._request
            def disconnect(frame):
                assert send(frame) == 1
                raise ConnectionResetError("lost terminal reply")
            with patch.object(c, "_request", disconnect):
                ticket = fails(Unresolved, lambda: c.write("BR.CAS", K, peer("BR.GETV", K)[1],
                                                           17, retention_ms=1200)).ticket
            assert c.pending() == [ticket]
            wal = Path(str(path)+"-wal").read_bytes()
            assert wal
            for n, portion in enumerate([b"", wal[:len(wal)//3]]):
                restored = folder/f"copy{n}"
                copyfile(path, restored)
                if portion:
                    Path(str(restored)+"-wal").write_bytes(portion)
                for _ in range(2):
                    stale = Client(restored, port=port)
                    assert not stale.pending()
                    fails(KeyError, lambda: stale.resolve(ticket.id))
        assert peer("BR.GET", K) == b"17"
        assert peer("BR.SET", K, 10) == "OK"
        wait(lambda: str(peer("BR.RESULT", K, ticket.id)).startswith("-IDEXPIRED"))
        fails(Unresolved, lambda: c.resolve(ticket.id, refresh=True))
        truth = Request("CAS", 10, 17, True, False, False)
        assert truth.effect() == 17 and truth.outcome() == "unknown" and peer("BR.GET", K) == b"10"
        print("P42 negative", ticket.id.hex(), "lost WAL 10 17 10 expired unknown")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        negative(Path(tmp))
