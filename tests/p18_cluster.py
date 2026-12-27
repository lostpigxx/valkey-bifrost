"""Handoff changes slot authority, not the protected dataset or its generation."""
from pathlib import Path
from tempfile import TemporaryDirectory

from p17_cluster import check
from p18_restore import Control, ROUTE, Relay, Paused, Evidence


def handoff(root):
    def connect(src, dst, *, pause=False):
        c = Control(root/"control", src, dst, **ROUTE)
        if pause:
            c.provision()
            return Paused(c)
        assert set(Evidence(c).require_consistent().values()) == {"confirmable"}
        assert c.current()[0]["generation"] == 1
        return Relay(c)
    check(root, connect)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p18-cluster-") as folder:
        handoff(Path(folder))
