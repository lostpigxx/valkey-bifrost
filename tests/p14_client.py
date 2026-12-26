"""Check persistence before send, uncertainty after send and query-only recovery."""
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys

from gate import Gate
from module import Client as Raw, ROOT, valkey
from p9_keys import A, B, F
from regions import split
from restore import ctl
from stack import tikv, wait

SDK = ROOT/"clients/python"
sys.path.insert(0, str(SDK))
from bifrost import Client, ProtocolError, ServerError, Unresolved, _read


def fails(kind, call):
    try:
        call()
    except kind as exc:
        return exc
    raise AssertionError(f"expected {kind}")


def basics(folder, port):
    path = folder/"client.db"
    c = Client(path, port=port)
    assert c.pending() == []
    v = c.read("BR.VERSION", A)[1]
    first = c.write("br.cas", A, v, F, label=F)
    assert first.applied and first.ticket.label == F
    assert c.read("BR.GETV", A)[0] == F
    conflict = c.write("BR.CASDEL", A, v)
    assert not conflict.applied
    (_, a), (_, b) = c.read("BR.MGETV", A, B)
    plan = ((A, a, "SET", b"1"), (B, b, "PX", 600000, b"2"))
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda _: c.apply(*plan), range(12)))
    assert len({r.ticket.id for r in results}) == 12 and sum(r.applied for r in results) == 1
    for r in [first, conflict, *results]:
        assert r.ticket.key == A and Client(path, port=1).resolve(r.ticket.id) == r
    fails(ServerError, lambda: c.write("BR.CASDEL", A, b"broken"))
    assert not c.pending()
    fails(ValueError, lambda: c.read("BR.CASDEL", A, a))
    fails(ValueError, lambda: c.write("BR.SET", A, F))
    fails(ValueError, lambda: c.write("BR.CASDEL", A, a, retention_ms=86400001))
    fails(KeyError, lambda: c.resolve(b"other"))
    assert c.read("BR.GETV", A)[0] == b"1"
    for line in (b"", b":1", b":01\r\n", b"$2\r\n1\r\n", b"!\r\n", b"*3\r\n:1\r\n"):
        fails(ProtocolError, lambda: _read(BytesIO(line)))
    print("Journal restart, binary data, competing writes and malformed replies passed")


def sent_once(path):
    calls = []

    class Broken(Client):
        def _request(self, parts):
            calls.append(parts)
            if len(calls) == 1:
                assert self.pending()[0].id == parts[-1]
                raise ConnectionResetError()
            return [b"MISSING", None]

    c = Broken(path)
    ticket = fails(Unresolved, lambda: c.write("BR.MCAS", 1, A, b"token", F)).ticket
    assert ticket.key == A
    for _ in range(3):
        fails(Unresolved, lambda: Broken(path).resolve(ticket.id))
    assert len(calls) == 4 and calls[1:] == [(b"BR.RESULT", A, ticket.id, b"WITHSTATUS")]*3
    assert c.pending() == [ticket]
    class Blocked(Client):
        def _request(self, parts):
            assert parts == calls[-1]
            raise ServerError("IDEXPIRED result unavailable")

    assert "IDEXPIRED" in str(fails(Unresolved, lambda: Blocked(path).resolve(ticket.id)))
    assert c.pending() == [ticket]
    print("Three MISSING responses and an expired ID never resubmitted the command")


def killed(pd, folder, port):
    path = folder/"staged.db"
    gate_dir = folder/"stage"
    gate_dir.mkdir()
    gate = Gate(gate_dir, "staged")
    c = Client(path, port=port)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=60000", with_process=True, env=gate.env) as pair:
        gated, proc = pair
        script = """import sys
from bifrost import Client
c = Client(sys.argv[1], port=int(sys.argv[2]), timeout=65)
v = c.read('BR.GETV', b'{demo}journal')[1]
c.write('BR.CAS', b'{demo}journal', v, b'durable', label=b'test')
"""
        with subprocess.Popen([sys.executable, "-c", script, path, str(gated)], cwd=SDK) as child:
            try:
                gate.reached(proc)
                child.kill()
                assert child.wait(timeout=10) < 0
                ticket, = c.pending()
                assert ticket.key == b"{demo}journal" and ticket.label == b"test"
                assert fails(Unresolved, lambda: c.resolve(ticket.id)).reason == "MISSING"
            finally:
                gate.resume()
        with Raw(port) as raw:
            wait(lambda: raw("BR.RESULT", ticket.key, ticket.id) == 1)
    assert Client(path, port=port).resolve(ticket.id).applied
    assert not c.pending() and c.read("BR.GETV", ticket.key)[0] == b"durable"
    print("Killed caller at staged, observed MISSING then COMMITTED after restart")


def lost(pd, folder, port, point, want):
    directory = folder/point
    directory.mkdir()
    gate = Gate(directory, "lost_ack")
    path = directory/"db"
    key = b"{demo}"+point.encode()
    gate.resume()
    with valkey(f"pd_endpoints={pd}", env=gate.env) as gated:
        c = Client(path, port=gated)
        v = c.read("BR.GETV", key)[1]
        with Raw(port) as other:
            if not want:
                assert other("BR.SET", key, "changed") == "OK"
        exc = fails(Unresolved, lambda: c.write("BR.CAS", key, v, F))
        assert str(exc.reason).startswith("UNKNOWN")
        assert c.pending() == [exc.ticket]
    result = Client(path, port=port).resolve(exc.ticket.id)
    assert result.applied == want
    assert not c.pending()
    print("Lost ACK recovered", int(want))


def main(tmp):
    sent_once(tmp/"offline")
    for kind in ("memory", "tikv"):
        (tmp/kind).mkdir()
    with valkey("backend=memory") as p:
        basics(tmp/"memory", p)
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as p:
            basics(tmp/"tikv", p)
            killed(pd, tmp, p)
            lost(pd, tmp, p, "success", True)
            lost(pd, tmp, p, "conflict", False)
            assert "checked records=" in ctl(pd, 903, "check", 1, 1)
        assert separated()


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p14-") as tmp:
        main(Path(tmp))
