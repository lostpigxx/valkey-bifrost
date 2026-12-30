"""V1-P3.5. Fixed operations across two non-overlapping local processes."""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from module import Client, valkey
from stack import HOST, ports, server, tikv, wait
from v1_p1 import RESP
from v1_p2 import cli, client

VALUE = b"persistent\x00\xff\r\n"


@contextmanager
def frontend(command, port):
    def ready():
        with Client(port) as probe:
            return probe("PING") == "PONG"

    # server() creates a fresh working directory which disappears on exit.
    with server(command(port)) as proc:
        wait(ready, proc)
        with client(port, protocol=3, retry=Retry(NoBackoff(), 0)) as c:
            yield proc, c


def expiry_window(c, key):
    start = monotonic()
    ttl = c.pttl(key)
    end = monotonic()
    assert ttl > 0, (key, ttl)
    return ttl, start + ttl / 1000, end + ttl / 1000


def replace(command, *, native):
    old_port, new_port = ports(2)
    with frontend(command, old_port) as (old, c):
        if native:
            assert c.config_get("appendonly")["appendonly"] == "yes"
            assert c.config_get("appendfsync")["appendfsync"] == "always"
        assert cli(old_port, "SET", "saved", stdin=VALUE).stdout == b"OK\n"
        assert c.get("saved") == VALUE
        assert c.set("deleted", "gone") and c.delete("deleted") == 1
        assert c.set("gap", "old") and c.expire("gap", 60)
        assert c.set("clock", "alive") and c.expire("clock", 4)
        assert c.set("seconds", "new", ex=4)
        assert c.set("millis", "new", px=4500)
        deadlines = {key: expiry_window(c, key) for key in ("clock", "seconds", "millis")}
        sleep(0.35)  # Age the key before stopping traffic to expose a reset TTL.
        # A client stops after SET is acknowledged, before it can send EXPIRE.
        assert c.set("gap", "new")
        stopped = monotonic()

    assert old.poll() is not None
    with frontend(command, new_port) as (new, c):
        assert c.get("saved") == VALUE
        read = monotonic()
        assert c.set("after", "confirmed")
        written = monotonic()
        for key, (before, earliest, latest) in deadlines.items():
            after, lower, upper = expiry_window(c, key)
            # Allow for the storage clock's granularity and local scheduling.
            assert after < before - 250 and lower <= latest + 0.15 and upper >= earliest - 0.15
            assert c.get(key) == (b"alive" if key == "clock" else b"new")
            print(key, "PTTL before / after", before, after)
        assert cli(new_port, "GET", "after").stdout == b"confirmed\n"
        assert c.get("deleted") is None and c.pttl("deleted") == -2
        assert c.get("gap") == b"new" and c.pttl("gap") == -1
        print("processes", old.pid, new.pid, "ports", old_port, new_port,
              "ms to verified GET / acknowledged SET",
              round((read - stopped) * 1000), round((written - stopped) * 1000))
        print("interrupted SET + EXPIRE left PTTL -1")
        for key, (_, earliest, latest) in deadlines.items():
            wait(lambda: c.pttl(key) == -2, timeout=6)
            assert earliest - 0.15 <= monotonic() <= latest + 0.5, key
            assert c.get(key) is None
        assert c.get("saved") == VALUE
        print("original expiry, binary value, deletion and new write verified")


def module_control(pd):
    # Separate from the standard-client comparison. No native Valkey data
    # directory or Bifrost frontend state is passed to this process.
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("GET", "saved") is None and c("BR.GET", "saved") == VALUE
        assert c("BR.GET", "after") == b"confirmed"
        assert c("BR.GET", "gap") == b"new" and c("BR.PTTL", "gap") == -1
        for option, duration in [("EX", 60), ("PX", 60000)]:
            value = f"using-{option}".encode()
            assert c("BR.SET", "gap", value, option, duration) == "OK"
            assert c("BR.GET", "gap") == value
            assert 0 < c("BR.PTTL", "gap") <= 60000
    print("shared TiKV state and BR.SET EX/PX verified through the module")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("This check requires Python assertions")
    print("redis-py", redis.__version__, "RESP3, redis-cli RESP2")
    with TemporaryDirectory() as data:
        print("native Valkey, retain AOF directory")
        replace(lambda port: ["valkey-server", "--bind", HOST, "--port", str(port),
                              "--dir", data, "--save", "", "--appendonly", "yes",
                              "--appendfsync", "always"], native=True)
        assert any(p.stat().st_size for p in Path(data).rglob("*.aof"))
    with tikv() as pd:
        print("Bifrost, retain PD and TiKV")
        replace(lambda port: [RESP, pd, str(port)], native=False)
        module_control(pd)
