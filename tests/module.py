"""Black-box tests against real Valkey. Uses only the Python standard library."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import os
import random
from pathlib import Path
import socket
import sys
import time

from stack import HOST, ports, server, wait

ROOT = Path(__file__).resolve().parents[1]
EXT = "dylib" if sys.platform == "darwin" else "so"
MODULE = Path(os.environ.get("BIFROST_MODULE", ROOT / f"target/debug/libbifrost.{EXT}")).resolve()
PD = os.environ.get("BIFROST_TEST_PD")


def encode(*args):
    parts = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(parts) + b"".join(
        b"$%d\r\n" % len(v) + v + b"\r\n" for v in parts)


class Client:
    def __init__(self, port):
        self.conn = socket.create_connection((HOST, port), timeout=10)
        self.file = self.conn.makefile("rb")

    def __enter__(self):
        return self

    def __exit__(self, *unused):
        self.file.close()
        self.conn.close()

    def read(self):
        line = self.file.readline()
        assert line.endswith(b"\r\n"), line
        tag, body = line[:1], line[1:-2]
        if tag == b"+":
            return body.decode()
        if tag == b"-":
            return "-" + body.decode()
        if tag == b",":
            return float(body)
        if tag == b":":
            return int(body)
        if tag == b"_" or (tag in (b"$", b"*") and body == b"-1"):
            return None
        if tag == b"$":
            data = self.file.read(int(body))
            assert self.file.read(2) == b"\r\n"
            return data
        if tag == b"*":
            return [self.read() for _ in range(int(body))]
        if tag == b"~":
            return {self.read() for _ in range(int(body))}
        if tag == b"%":
            return {self.read(): self.read() for _ in range(int(body))}
        raise AssertionError(line)

    def __call__(self, *args):
        self.conn.sendall(encode(*args))
        return self.read()

    def stats(self):
        return {k: int(v) for k, v in (line.split(":", 1) for line in
                self("INFO", "bifrost").decode().splitlines() if ":" in line)}


@contextmanager
def valkey(*options, port=None, cluster=False, with_process=False, env=None):
    port = port or ports(1)[0]
    cmd = ["valkey-server", "--bind", HOST, "--port", str(port), "--save", "",
           "--appendonly", "no", "--io-threads", "4", "--enable-module-command", "local"]
    if cluster:
        cmd += ["--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf"]
    cmd += ["--loadmodule", str(MODULE), *options]
    with server(cmd, env=env) as proc:
        def ready():
            with Client(port) as c:
                return c("PING") == "PONG" and f"process_id:{proc.pid}\r\n".encode() in c("INFO", "server")
        wait(ready, proc)
        yield (port, proc) if with_process else port


def commands(port):
    with Client(port) as c:
        assert c("BR.SET", b"\0\xff", b"a\0b") == "OK"
        assert c("BR.GET", b"\0\xff") == b"a\0b"
        assert c("GET", b"\0\xff") is None
        assert c("BR.DEL", b"\0\xff") == 1
        assert c("BR.DEL", b"\0\xff") == 0
        assert c("BR.GET", b"\0\xff") is None
        assert c("BR.SET", "", "") == "OK"
        assert c("BR.GET", "") == b""
        assert c("BR.SET", "n", "not-int") == "OK"
        assert c("BR.INCRBY", "n", 1).startswith("-ERR")
        assert c("BR.GET", "n") == b"not-int"
        assert c("BR.SET", "n", 2**63-1) == "OK"
        assert c("BR.INCRBY", "n", 1).startswith("-ERR")
        assert c("BR.GET", "n") == b"9223372036854775807"
        assert c("BR.DEL", "n", "extra").startswith("-CROSSSLOT")
        assert c("BR.SET", "n", "x", "EX", 0).startswith("-ERR")
        assert c("BR.SET", "n", 4, "EX", 1) == "OK"
        assert c("BR.INCRBY", "n", -1) == 3
        assert c("BR.SET", "persist", 9, "EX", 1) == "OK"
        assert c("BR.SET", "persist", 8) == "OK"
        assert c("SELECT", 1) == "OK"
        assert c("BR.GET", "n").startswith("-ERR")
        assert c("SELECT", 0) == "OK"
        assert c("MULTI") == "OK"
        assert c("BR.GET", "n") == "QUEUED"
        assert c("EXEC")[0].startswith("-ERR")
        assert c("EVAL", "return redis.call('br.get',KEYS[1])", 1, "n").startswith("-")
        time.sleep(1.05)
        assert c("BR.GET", "n") is None
        assert c("BR.INCRBY", "n", -7) == -7
        assert c("BR.GET", "persist") == b"8"
        assert c("DBSIZE") == 0
        assert c("HELLO", 3)[b"proto"] == 3
        assert c("BR.GET", "missing") is None
        assert c("BR.GET", "n") == b"-7"
        assert c("BR.SET", "hot", 0) == "OK"

    def incr(count):
        with Client(port) as c:
            c.conn.sendall(encode("BR.INCRBY", "hot", 1) * count)
            return [c.read() for _ in range(count)]

    with ThreadPoolExecutor(10) as pool:
        results = sum(pool.map(incr, [20] * 10), [])
    assert sorted(results) == list(range(1, 201)), results[:20]
    with Client(port) as c:
        assert c("BR.GET", "hot") == b"200"
        print("Protocol, TTL, 200 pipelined increments", c.stats(), flush=True)
        assert c("MODULE", "UNLOAD", "bifrost") == "OK"
        assert c("MODULE", "LOAD", str(MODULE), "backend=memory") == "OK"
        assert c("BR.GET", "hot") is None


def lost_replies(port):
    # Wait for admission, not for replies. Drop clients in a deterministic
    # shuffled order while the hot slot still has writes queued.
    n = 64
    with Client(port) as ctrl:
        assert ctrl("BR.SET", "lost", 0) == "OK"
        start = ctrl.stats()["bifrost_accepted"]
        with ExitStack() as stack:
            clients = [stack.enter_context(Client(port)) for _ in range(n)]
            random.Random(42).shuffle(clients)
            for conn in clients:
                conn.conn.sendall(encode("BR.INCRBY", "lost", 1))
            wait(lambda: ctrl.stats()["bifrost_accepted"] == start + n)
        wait(lambda: ctrl.stats()["bifrost_inflight"] == 0)
        assert ctrl("BR.GET", "lost") == str(n).encode()
        print("All 64 admitted increments survived discarded replies", ctrl.stats(), flush=True)
        assert ctrl("MODULE", "UNLOAD", "bifrost") == "OK"


def lifecycle():
    # Simulate a PD endpoint accepting TCP connections but returning no RPC reply.
    with socket.socket() as stalled:
        stalled.bind((HOST, 0))
        stalled.listen(64)
        endpoint = f"{HOST}:{stalled.getsockname()[1]}"
        with valkey(f"pd_endpoints={endpoint}", "max_inflight=1", "timeout_ms=400") as port, Client(port) as c:
            with Client(port) as other:
                other.conn.sendall(encode("BR.GET", "held"))
                wait(lambda: c.stats()["bifrost_inflight"] == 1)
                assert c("PING") == "PONG"
                assert c("BR.SET", "busy", 1).startswith("-BUSY")
            wait(lambda: c.stats()["bifrost_inflight"] == 0)
            with Client(port) as other:
                cid = other("CLIENT", "ID")
                other.conn.sendall(encode("BR.INCRBY", "pending", 1))
                wait(lambda: c.stats()["bifrost_inflight"] == 1)
                assert c("CLIENT", "UNBLOCK", cid, "TIMEOUT") == 1
                assert other.read().startswith("-UNKNOWN")
            wait(lambda: c.stats()["bifrost_inflight"] == 0)
            assert c("BR.INCRBY", "pending", 1).startswith("-UNKNOWN")
            stats = c.stats()
            print("Disconnect and timeout", stats, flush=True)
            assert stats["bifrost_unknown"] >= 1 and stats["bifrost_commit_unconfirmed"] == 0
            assert stats["bifrost_disconnects"] >= 1 and stats["bifrost_rejected"] == 1
            assert stats["bifrost_client_timeouts"] >= 1 and stats["bifrost_timeouts"] >= 1
            assert c("MODULE", "UNLOAD", "bifrost") == "OK"


if __name__ == "__main__":
    assert MODULE.is_file(), MODULE
    if PD:
        with valkey(f"pd_endpoints={PD}") as port:
            commands(port)
        with valkey(f"pd_endpoints={PD}") as port, Client(port) as client:
            assert client("BR.GET", "hot") == b"200"
            print("Valkey restart with TiKV passed")
            lost_replies(port)
    else:
        with valkey("backend=memory") as port:
            commands(port)
        lifecycle()
