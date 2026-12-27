"""The CLI must not silently downgrade a protected queue."""
import json

from module import Client as Raw
from p18_admin import cli, config, connect
from p18_control import fixture
from p18_guard import Relay, publish, OPTIONS, score
from p20_commands import reject


def check(root, ports):
    for ext in (False, True):
        folder = root/str(ext)
        folder.mkdir()
        cfg = config(folder, ports, ext)
        data = json.loads(cfg.read_text())

        def save():
            cfg.write_text(json.dumps(data))

        for side in ("source", "target"):
            data[side]["protected"] = "true"
            save()
            assert cli(cfg, "enroll", ok=False)["error"] == "ValueError"
            data[side]["protected"] = True
        if ext:
            save()
            assert cli(cfg, "enroll", ok=False)["error"] == "ValueError"
            del data["target"]["protected"]
            data["source"]["name"] = b"other".hex()
        assert not (folder/"independent").exists()
        save()
        cli(cfg, "enroll")
        c = connect(cfg)
        w = Relay(c)
        eid = publish(w.queue)
        assert w.deliver(eid, 60000, **OPTIONS) and score(c) == b"10"
        assert cli(cfg, "audit")["events"] == {eid.hex(): "delivered"}
        for i, side in enumerate(("source",) if ext else ("source", "target")):
            with Raw(data[side]["port"]) as peer:
                marker = c.sites[i].key
                assert peer("BR.PROTECTION", marker)[0] == 20
                reject(peer, ("BR.DEL", marker))
            data[side]["protected"] = False
            save()
            assert cli(cfg, "status", ok=False)["error"] == "Isolated"
            data[side]["protected"] = True
            save()
        cli(cfg, "freeze")
        assert cli(cfg, "apply", cli(cfg, "plan")["plan"])["generation"] == 2
        assert score(connect(cfg)) == b"10"
        print("CLI protected enrollment, stale configuration, ACK and rotation passed", ext)


if __name__ == "__main__":
    fixture(check)
