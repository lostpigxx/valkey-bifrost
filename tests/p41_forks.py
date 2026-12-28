"""Two independently writable W35 copies really do admit different D35 decisions."""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from p35_rollback import generations, key, cluster, attach, install, verify, markers
from bifrost_checkpoint import Witness
from bifrost_durable import backup_sqlite


@contextmanager
def candidates(root):
    with generations(root) as (old, _, image), cluster() as (_, a), cluster() as (_, b):
        path, pin, files = image
        manifest = verify(path, pin, **files)
        options = []
        for i, authority in enumerate([a,b]):
            folder = root/f"new{i}"
            folder.mkdir()
            group = [attach(folder, authority, c) for c in old]
            for k, c in zip(files["controls"], group, strict=True):
                install(c, files["controls"][k], manifest["controls"][k]["digest"])
            options.append(group)
        yield old, options, image


def snapshot(group):
    return [c.current() for c in group], markers(group)


def negative(root):
    with candidates(root) as (old, options, image):
        p = key(old[0])
        w = Witness(root/"original")
        first = w.initialize(p)
        duplicate = Witness(root/"other").initialize(p)
        assert first["state"]["instance"] != duplicate["state"]["instance"]
        before = snapshot(old+sum(options, []))
        mark = w.publish(first["latest"], old, *image)["latest"]
        path, _, files = image
        decisions = set()
        for i, new in enumerate(options):
            clone = Witness(root/f"copy{i}")
            backup_sqlite(w.log.path, clone.log.path)
            plan = clone.plan(mark, old, new, path, files, rebind=True)
            claim = clone.execute("claim", mark, old, new, path, files, plan["plan"], plan["approval"])
            assert claim["state"]["phase"] == "claimed"
            decisions.add(claim["state"]["approval"])
        assert len(decisions) == 2 and w.inspect(mark)["state"]["phase"] == "ready"
        assert snapshot(old+sum(options, [])) == before
        print("P41 negative duplicate producer rolled back ready two claims", *sorted(decisions))


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        negative(Path(tmp))
