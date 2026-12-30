"""V1-P2. Requires redis-cli and redis-py 7.1.0. Only uses local test instances."""
from contextlib import ExitStack, contextmanager
import os
import socketserver
import subprocess
import threading
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from module import Client, encode, valkey
from stack import HOST, restartable_tikv, wait
from v1_p1 import candidate


def cli(port, *args, proto=2, stdin=None, check=True):
    options = ["-3"] if proto == 3 else []
    if stdin is not None:
        options.append("-x")
    env = os.environ.copy()
    env.pop("REDISCLI_AUTH", None)
    cmd = ["redis-cli", "-h", HOST, "-p", str(port), "--raw", "-e", *options, *map(str, args)]
    return subprocess.run(cmd, input=stdin, capture_output=True, env=env, check=check, timeout=12)


def client(port, **options):
    return redis.Redis(host=HOST, port=port, socket_timeout=10, **options)


def response(stream):
    """Read one complete reply, including a RESP3 HELLO map, without re-encoding it."""
    header = stream.readline()
    if not header:
        return b""
    if header.startswith(b"$") and header != b"$-1\r\n":
        return header + stream.read(int(header[1:]) + 2)
    if header[:1] in (b"*", b"%"):
        count = int(header[1:]) * (2 if header.startswith(b"%") else 1)
        return header + b"".join(response(stream) for _ in range(count))
    return header


@contextmanager
def observe(target, *, drop_first=None, on_drop=None):
    """Observe one test client, dropping only the first matching (command, reply)."""
    events = []

    class Observer(socketserver.StreamRequestHandler):
        timeout = 12

        def handle(self):
            with Client(target) as upstream:
                while line := self.rfile.readline(32):
                    assert line.startswith(b"*") and 1 <= int(line[1:]) <= 8
                    args = []
                    for _ in range(int(line[1:])):
                        size = int(self.rfile.readline(32)[1:])
                        assert 0 <= size <= 256
                        args.append(self.rfile.read(size))
                        assert self.rfile.read(2) == b"\r\n"
                    assert args[0] in (b"CLIENT", b"PING", b"HELLO", b"INCRBY", b"SET")
                    upstream.conn.sendall(encode(*args))
                    reply = response(upstream.file)
                    if not reply:
                        return
                    drop = (drop_first == (args[0], reply) and not any(e[2] for e in events))
                    events.append((args, reply, drop))
                    if drop:
                        if on_drop:
                            on_drop()
                        return
                    self.wfile.write(reply)

    with socketserver.TCPServer((HOST, 0), Observer) as server:
        worker = threading.Thread(target=server.serve_forever, args=(0.02,))
        worker.start()
        try:
            yield server.server_address[1], events
        finally:
            server.shutdown()
            worker.join()


def handshake(target):
    for proto in (2, 3):
        for tool in ("redis-cli", "redis-py"):
            with observe(target) as (port, events):
                if tool == "redis-cli":
                    assert cli(port, "PING", proto=proto).stdout == b"PONG\n"
                else:
                    options = {"protocol": 3} if proto == 3 else {}
                    with client(port, **options) as c:
                        assert c.ping() is True
            assert events[-1][:2] == ([b"PING"], b"+PONG\r\n")
            if proto == 3:
                assert events[0][0] == [b"HELLO", b"3"]
            if tool == "redis-py":
                assert any(cmd[:2] == [b"CLIENT", b"SETINFO"] for cmd, _, _ in events)
            print(tool, proto, [(cmd, answer.splitlines()[0]) for cmd, answer, _ in events])


def commands(port, proto):
    key = f"p2:{proto}"

    def run(*args, stdin=None):
        return cli(port, *args, proto=proto, stdin=stdin).stdout

    with client(port, protocol=proto) as c:
        value = bytes(range(256)) + b"\r\n\0"
        assert run("SET", key, stdin=value) == b"OK\n"
        assert c.get(key) == value
        assert c.set(key, b"") is True
        assert run("GET", key) == b"\n" and c.get(key) == b""
        assert run("DEL", key) == b"1\n" and c.get(key) is None
        assert c.pttl(key) == -2 and c.expire(key, 60) is False
        assert run("INCRBY", key, -3) == b"-3\n" and c.get(key) == b"-3"
        assert c.pttl(key) == -1 and run("EXPIRE", key, 60) == b"1\n"
        assert c.incrby(key, 5) == 2 and run("GET", key) == b"2\n"
        assert 0 < int(run("PTTL", key)) <= 60000
        assert c.expire(key, 0) is True and c.pttl(key) == -2

        with c.pipeline(transaction=False) as pipe:
            out = (pipe.set(key, 40).incrby(key, 2).get(key).expire(key, 60)
                   .set(key, b"v").pttl(key).delete(key).get(key).execute())
            assert out == [True, 42, b"42", True, True, -1, 1, None], out
            assert [type(v) for v in out] == [bool, int, bytes, bool, bool, int, int, type(None)]
        for value in [b"not-int", b"01", b"9223372036854775807"]:
            assert c.set(key, value)
            try:
                c.incrby(key, 1)
            except redis.ResponseError:
                pass
            else:
                raise AssertionError("invalid increment succeeded")
            assert c.get(key) == value
        assert c.delete(key) == 1 and c.delete(key) == 0
        keys = [f"{{p2}}:{i}" for i in range(16)]
        for k in keys:
            assert c.set(k, b"v")
        assert c.delete(*keys) == 16
        assert c.set(keys[0], b"x") and c.delete(keys[0], keys[0]) == 1
    print("RESP", proto, "binary, integer, TTL, DEL and pipeline types passed")


def reject(port):
    with Client(port) as c:
        assert c("CLIENT", "SETINFO", "LIB-NAME", "probe").startswith("-ERR")
        assert c("CLIENT", "MAINT_NOTIFICATIONS", "ON").startswith("-ERR")
        assert c("SET", "{a}k", 3) == "OK"
        assert c("SET", "{b}k", 5) == "OK"
        assert c("DEL", "{a}k", "{b}k").startswith("-CROSSSLOT")
        assert c("EXPIRE", "{a}k", 100, "NX").startswith("-ERR")
        assert c("INCRBY", "{a}k", 1, "ID", "123:a").startswith("-ERR")
        assert c("PTTL", "{a}k") == -1
        assert c("GET", "{a}k") == b"3" and c("GET", "{b}k") == b"5"
    with client(port, retry=Retry(NoBackoff(), 0)) as c:
        try:
            with c.pipeline() as p:
                p.set("uncommitted", 1).execute()
        except redis.RedisError:
            pass
        else:
            raise AssertionError("MULTI accepted")
        assert c.get("uncommitted") is None
    print("CROSSSLOT, extension syntax and transactional pipeline rejected")


def lost_reply(target):
    for kind in ("cli", "default", "no-retry"):
        key = f"lost:{kind}"
        with observe(target, drop_first=(b"INCRBY", b":1\r\n")) as (port, events):
            if kind == "cli":
                result = cli(port, "INCRBY", key, 1, check=False)
                assert result.returncode != 0
                outcome = f"exit {result.returncode}"
            else:
                options = {} if kind == "default" else {"retry": Retry(NoBackoff(), 0)}
                with client(port, **options) as c:
                    try:
                        outcome = c.incrby(key, 1)
                    except redis.ConnectionError:
                        outcome = "disconnected"
        increments = [(reply, drop) for cmd, reply, drop in events if cmd[0] == b"INCRBY"]
        with client(target) as reader:
            final = reader.get(key)
        print("lost reply", kind, increments, "client", outcome, "stored", final)
        assert increments[0] == (b":1\r\n", True)
        if kind == "default":
            # Characterize the pinned client's retry, not an exactly-once guarantee.
            assert increments[1:] == [(b":2\r\n", False)] and outcome == 2 and final == b"2"
        else:
            assert len(increments) == 1 and final == b"1"
            if kind == "no-retry":
                assert outcome == "disconnected"


def after_restart(port, before, t0):
    with client(port) as c:
        assert c.get("durable") == b"saved"
        start = time.monotonic()
        remaining = c.pttl("clock")
        elapsed = time.monotonic() - t0
        print("restart PTTL", before, remaining, "elapsed ms", round(elapsed*1000))
        assert 0 < remaining < before - 250
        assert before - elapsed*1000 - 150 <= remaining <= before - (start-t0)*1000 + 150
        assert c.get("clock") == b"42"
        wait(lambda: c.pttl("clock") == -2, timeout=6)
        assert c.get("clock") is None and c.delete("clock") == 0
        assert cli(port, "PTTL", "clock").stdout == b"-2\n"


def outage(port):
    uncertain = False
    with client(port, retry=Retry(NoBackoff(), 0)) as c:
        for kind, operation in [("GET", lambda: c.get("durable")),
                                ("SET", lambda: c.set("offline", b"unconfirmed"))]:
            try:
                value = operation()
            except redis.ResponseError as exc:
                print("TiKV offline", kind, str(exc))
                uncertain = kind == "SET" and str(exc).startswith("UNKNOWN")
                assert str(exc).startswith("storage ") or uncertain
            else:
                raise AssertionError((kind, "unexpected success", value))
    return uncertain


def exercise():
    print("redis-py", redis.__version__, subprocess.check_output(["redis-cli", "--version"]).strip())
    print("native Valkey reference")
    with valkey("backend=memory") as port:
        handshake(port)
        for proto in (2, 3):
            commands(port, proto)
        lost_reply(port)
    print("Bifrost")
    with restartable_tikv() as (pd, start), ExitStack() as live:
        live.enter_context(start())
        with candidate(pd) as port:
            handshake(port)
            for proto in (2, 3):
                commands(port, proto)
            reject(port)
            lost_reply(port)
            with client(port) as c:
                assert c.set("durable", b"saved")
                assert c.set("clock", 40) and c.expire("clock", 4)
                assert c.incrby("clock", 2) == 42
                before = c.pttl("clock")
                t0 = time.monotonic()
                assert 0 < before <= 4000
        time.sleep(0.5)
        with candidate(pd, port):
            after_restart(port, before, t0)
            live.close()
            uncertain = outage(port)
            with start(), client(port) as c:
                wait(lambda: c.get("durable") == b"saved")
                assert c.get("clock") is None
                offline = c.get("offline")
                print("after TiKV restart, offline write observed", offline)
                assert offline is None or (uncertain and offline == b"unconfirmed")
                assert c.incrby("recovered", 1) == 1
                assert cli(port, "GET", "recovered").stdout == b"1\n"
    print("P2 checks complete")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P2 requires Python assertions")
    exercise()
