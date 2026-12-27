"""Immutable, content-addressed segments of the P18 SQLite control history."""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
from stat import S_ISREG
from struct import Struct
from tempfile import NamedTemporaryFile

from bifrost_control import digest, pack
from bifrost_dataset import Isolated

HEADER = Struct(">8sQQ32s")
MAGIC = b"BFRSTL22"
MAX_ROW = 8 * 1024 * 1024


def decode(data):
    if not isinstance(data, bytes) or not 0 < len(data) <= MAX_ROW:
        raise Isolated("invalid control record length")
    try:
        record = json.loads(data)
        if isinstance(record, dict) and pack(record) == data:
            return record
    except (ValueError, RecursionError):
        pass
    raise Isolated("invalid control record")


def _header(start, stop, previous):
    if (type(start) is not int or type(stop) is not int or not 0 <= start < stop < 2**63
            or not isinstance(previous, bytes) or len(previous) != 32):
        raise Isolated("invalid segment interval")
    return HEADER.pack(MAGIC, start, stop, previous)


def filename(directory, seal):
    if not isinstance(seal, bytes) or len(seal) != 32:
        raise Isolated("invalid segment identity")
    return Path(directory)/(seal.hex()+".bf22")


@contextmanager
def _open(path):
    # No implicit creation, link traversal or blocking on a misplaced FIFO.
    with open(path, "rb", opener=lambda name, flags: os.open(
            name, flags | os.O_NOFOLLOW | os.O_NONBLOCK)) as stream:
        if not S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise Isolated("expected a regular segment file")
        yield stream


def read(directory, seal, start, stop, previous):
    """Exhaust this iterator before trusting any row. The final digest covers EOF."""
    header = _header(start, stop, previous)
    check = sha256(header)
    try:
        with _open(filename(directory, seal)) as stream:
            if stream.read(HEADER.size) != header:
                raise Isolated("segment does not extend the previous record")
            for n in range(start, stop):
                line = stream.readline(MAX_ROW+1)
                if not line.endswith(b"\n"):
                    raise Isolated("short or oversized segment record")
                data = line[:-1]
                check.update(line)
                link = digest(n, previous, data)
                yield n, previous, data, link
                previous = link
            if stream.read(1) or check.digest() != seal:
                raise Isolated("segment checksum or length mismatch")
    except OSError as exc:
        raise Isolated("unavailable segment") from exc


def publish(directory, start, stop, previous, records):
    """Flush the immutable file and directory before allowing any SQL removal."""
    header = _header(start, stop, previous)
    check = sha256(header)
    temp = NamedTemporaryFile(dir=directory, prefix=".building-", delete=False)
    path = Path(temp.name)
    try:
        with temp as out:
            out.write(header)
            expected = start
            for n, data in records:
                if n != expected or n >= stop:
                    raise Isolated("unexpected control record number")
                decode(data)
                expected += 1
                line = data+b"\n"
                out.write(line)
                check.update(line)
            if expected != stop:
                raise Isolated("missing control record")
            out.flush()
            os.fsync(out.fileno())
        seal = check.digest()
        try:
            os.link(path, filename(directory, seal))
        except FileExistsError:
            # A previous interrupted attempt may have published the same bytes.
            pass
    finally:
        path.unlink()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    for _ in read(directory, seal, start, stop, previous):
        pass
    return seal
