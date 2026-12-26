"""Synchronize a single fault in a private Valkey or bifrost-ctl child."""
from binascii import crc_hqx
from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from module import Client, MODULE, encode, valkey
from stack import wait


def slot(tag):
    return crc_hqx(tag.encode(), 0) % 16384


class Gate:
    def __init__(self, directory, point):
        self.path = Path(directory)
        self.env = dict(os.environ, BIFROST_TEST_DIR=directory, BIFROST_TEST_GATE=point)

    def reached(self, proc):
        wait((self.path / "reached").exists, proc, timeout=15)

    def resume(self):
        (self.path / "resume").touch()


def crash(proc):
    assert proc.poll() is None
    proc.kill()
    assert proc.wait(timeout=10) < 0


@contextmanager
def blocked(pd, point, command, *options, timeout=60000):
    with TemporaryDirectory(prefix="bifrost-gate-") as tmp:
        gate = Gate(tmp, point)
        with valkey(f"pd_endpoints={pd}", f"timeout_ms={timeout}", *options,
                    with_process=True, env=gate.env) as (port, proc), Client(port) as c:
            c.conn.settimeout(70)
            c.conn.sendall(encode(*command))
            gate.reached(proc)
            yield gate, proc, c


@contextmanager
def control(point, *args):
    with TemporaryDirectory(prefix="bifrost-ctl-") as tmp:
        gate = Gate(tmp, point)
        with subprocess.Popen([MODULE.parent/"bifrost-ctl", *map(str, args)], env=gate.env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
            try:
                gate.reached(proc)
                yield gate, proc
            finally:
                if proc.poll() is None:
                    proc.kill()


def complete(proc):
    out, err = proc.communicate(timeout=35)
    assert proc.returncode == 0, (out, err)
    return out.strip()
