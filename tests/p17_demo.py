"""Run the documented example twice against a disposable module."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from module import ROOT, valkey


if __name__ == "__main__":
    doc = (ROOT/"README.md").read_text()
    section = doc.split("## 跨槽订单与积分\n", 1)[1]
    demo = section.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    with TemporaryDirectory(prefix="p17-doc-") as folder, valkey("backend=memory") as port:
        script = f"import sys; sys.path.insert(0, {str(ROOT/'clients/python')!r})\n"+demo.replace("16379", str(port))
        for _ in range(2):
            out = subprocess.check_output([sys.executable, "-c", script], cwd=folder, timeout=25)
            assert out.splitlines() == [b"delivered", b"b'10'"], out
    print("README order ran twice with one target credit")
