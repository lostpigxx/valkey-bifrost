"""The documented SDK workflow against both disposable target adapters."""
from pathlib import Path
import json
import subprocess
import sys
from tempfile import TemporaryDirectory

from module import ROOT, valkey
from p18_admin import cli, connect, score


def check(folder, port, external):
    guide = (ROOT/"README.md").read_text().split("## 受保护的投递与接管\n", 1)[1]
    cfg = json.loads(guide.split("```json\n", 1)[1].split("\n```", 1)[0])
    cfg["source"]["port"] = cfg["target"]["port"] = port
    if external:
        cfg["target"] = dict(sqlite="consumer.sqlite", name=cfg["target"]["name"])
    file = folder/"flow.json"
    file.write_text(json.dumps(cfg))
    snippet = guide.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    script = f"import sys; sys.path.insert(0, {str(ROOT/'clients/python')!r})\n"+snippet
    cli(file, "enroll")
    assert cli(file, "status")["mode"] == "active"
    for _ in range(2):
        out = subprocess.check_output([sys.executable, "-c", script], cwd=folder, timeout=45)
        assert out.strip() == b"delivered"
        assert score(connect(file)) == b"10"
    assert list(cli(file, "audit")["events"].values()) == ["delivered"]
    print("README order twice, one credit passed", external)


if __name__ == "__main__":
    for external in (False, True):
        with TemporaryDirectory(prefix="p18-docs-") as tmp, valkey("backend=memory") as port:
            check(Path(tmp), port, external)
