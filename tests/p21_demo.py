"""Run the phase guide example twice and verify both independent results."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from module import ROOT, valkey


if __name__ == "__main__":
    text = (ROOT/"phase21.md").read_text().split("## 使用示例", 1)[1]
    code = text.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    with TemporaryDirectory(prefix="p21-demo-") as tmp, valkey("backend=memory") as port:
        script = f"import sys; sys.path.insert(0, {str(ROOT/'clients/python')!r})\n"
        script += code.replace("16379", str(port))
        for i in range(2):
            out = subprocess.check_output([sys.executable, "-c", script], cwd=Path(tmp), timeout=30)
            assert out.splitlines() == [b"delivered", b"b'10' b'1'"]
    print("P21 documented workflow twice with two independent credits passed")
