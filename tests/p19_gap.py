"""A P18 assumption: a valid, old control image can forget a freeze."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3

from module import valkey
from p18_control import control, Isolated, fails
from bifrost_guard import Relay


def backup(src, dst):
    with closing(sqlite3.connect(src)) as first, closing(sqlite3.connect(dst)) as second:
        first.backup(second)


def gap(root, port):
    current = control(root, [port])
    current.provision()
    tip = current.current()[1]
    other = root/"fork"
    other.mkdir()
    backup(current.log.path, other/"witness")
    backup(current.log.path, root/"saved")
    marks = [s.read() for s in current.sites]
    current.freeze()
    fails(Isolated, lambda: Relay(current))
    fork = control(other, [port])
    assert fork.current()[1] == tip
    assert Relay(fork).generation == 1
    assert fork.current() != current.current()
    backup(root/"saved", current.log.path)
    old = control(root, [port])
    assert old.current()[1] == tip and marks == [s.read() for s in old.sites]
    assert Relay(old).queue.enqueue(b"after-freeze", b"accepted")
    fails(Isolated, lambda: Relay(fork))
    print("P18 negative control: independent copy stayed active, restored freeze lost, progress divergence detected")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p19-gap-") as t, valkey("backend=memory") as port:
        gap(Path(t), port)
