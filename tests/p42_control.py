"""An installed control chain cannot substitute for the original append identity."""
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

from p35_rollback import cluster, original, attach, fails, Isolated
from p18_resolve import answer, lost, Unresolved
from bifrost_transfer import checkpoint, install
from stack import wait


def run(root):
    with cluster() as (_, data), cluster() as (_, a), cluster() as (_, b):
        source = original(root/"live", data, a)[0]
        client = source.log.client
        write = client.write
        with patch.object(client, "write", lambda *args, **kw: write(*args, **dict(kw, retention_ms=2000))):
            with answer(client, lost):
                ticket = fails(Unresolved, source.freeze).ticket
        assert source.log.result(ticket) == "committed"
        backup = root/"history"
        trusted = checkpoint(source, backup)
        target = attach(root, b, source)
        install(target, backup, trusted)
        wait(lambda: str(a("BR.RESULT", ticket.key, ticket.id)).startswith("-IDEXPIRED"))
        assert source.log.result(ticket) == "committed"
        fails(Isolated, lambda: target.log.result(ticket))
        assert client.pending() == [ticket]
        assert list(target.log.history())[:-1] == list(source.log.history())
        print("P42 control", ticket.id.hex(), "expired immutable original installed rejected")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        run(Path(tmp))
