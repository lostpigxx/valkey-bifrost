"""A content address never allows overwriting a missing or damaged prerequisite."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"clients/python"))
from bifrost_control import digest, pack
from bifrost_dataset import Isolated
from bifrost_segments import HEADER, MAX_ROW, decode, filename, publish, read


def reject(call):
    try:
        call()
    except Isolated:
        return
    raise AssertionError("expected isolation")


def check(base):
    parent = bytes(range(32))
    rows = [(i, pack(dict(n=i, arbitrary="\n\x00\\\u1234"))) for i in range(7, 10)]
    head = parent
    expected = []
    for n, data in rows:
        link = digest(n, head, data)
        expected.append((n, head, data, link))
        head = link

    def write():
        return publish(base, 7, 10, parent, iter(rows))

    with ThreadPoolExecutor(8) as pool:
        seals = list(pool.map(lambda _: write(), range(16)))
    seal = seals[0]
    path = filename(base, seal)
    assert len(set(seals)) == 1 and list(base.iterdir()) == [path]
    original = path.read_bytes()
    assert sha256(original).digest() == seal

    def load():
        return list(read(base, seal, 7, 10, parent))

    assert load() == expected
    for broken in ([], rows[1:], rows[::-1], rows[:-1], rows+rows):
        reject(lambda: publish(base, 7, 10, parent, broken))
    for start, stop, previous in ((7, 10, bytes(32)), (6, 10, parent), (7, 9, parent),
                                  (7, 7, parent), (False, 10, parent), (7, 2**63, parent)):
        reject(lambda: list(read(base, seal, start, stop, previous)))
    for raw in (b"{}", b'{"a":42}'):
        assert pack(decode(raw)) == raw
    for raw in (b"", b"null", b"{}\n", b"\xff", b'{"a":1,"a":1}', b"x"*(MAX_ROW+1)):
        reject(lambda: decode(raw))
    for i in range(len(original)):
        path.write_bytes(original[:i]+bytes([original[i]^1])+original[i+1:])
        reject(load)
    for raw in (b"", original[:HEADER.size], original[:-1], original+b"x"):
        path.write_bytes(raw)
        reject(load)
        reject(write)
        assert path.read_bytes() == raw
    path.unlink()
    reject(load)
    other = base/"other"
    other.write_bytes(original)
    path.symlink_to(other)
    reject(load)
    reject(write)
    assert other.read_bytes() == original
    print("Concurrent segment publication, corruption at", len(original), "positions and alias refusal passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p22-format-") as tmp:
        check(Path(tmp))
