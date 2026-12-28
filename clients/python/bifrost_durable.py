"""Exclusive, same-directory publication of immutable recovery evidence."""
from pathlib import Path
from tempfile import NamedTemporaryFile
import os


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_full(out, data):
    if out.write(data) != len(data):
        raise OSError("short recovery file write")


def publish(path, body):
    """Never overwrite a prior decision. An exception after link requires inspection."""
    path = Path(path)
    temp = NamedTemporaryFile(dir=path.parent, prefix=".building-", delete=False)
    try:
        with temp as out:
            write_full(out, body)
            out.flush()
            os.fsync(out.fileno())
        os.link(temp.name, path)
    finally:
        Path(temp.name).unlink()
    sync_directory(path.parent)


def check_sqlite(path, *, tables=()):
    """A portable SQLite image has no dependent WAL or hot journal."""
    from contextlib import closing
    import sqlite3
    path = Path(path).absolute()
    for suffix in ("-wal", "-journal"):
        side = Path(str(path)+suffix)
        if side.exists() and side.stat().st_size:
            raise ValueError("standalone SQLite backup required")
    if not path.is_file() or not path.stat().st_size:
        raise ValueError("missing SQLite backup")
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("damaged SQLite backup")
        names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not set(tables) <= names:
            raise ValueError("incomplete SQLite schema")


def backup_sqlite(source, path):
    """Copy committed state (including WAL) through SQLite's online backup API."""
    from contextlib import closing
    import sqlite3
    path = Path(path)
    if any(Path(str(path)+suffix).exists() for suffix in ("", "-wal", "-shm", "-journal")):
        raise FileExistsError(path)
    with NamedTemporaryFile(dir=path.parent, prefix=".sqlite-", delete=False) as out:
        temp = Path(out.name)
    try:
        uri = Path(source).absolute().as_uri()+"?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db, closing(sqlite3.connect(temp)) as dest:
            dest.execute("PRAGMA synchronous=FULL")
            db.backup(dest)
            if dest.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                raise ValueError("could not close backup WAL")
        check_sqlite(temp)
        with temp.open("rb") as f:
            os.fsync(f.fileno())
        os.link(temp, path)
    finally:
        temp.unlink()
    sync_directory(path.parent)
    check_sqlite(path)


if __name__ == "__main__":
    from argparse import ArgumentParser
    parser = ArgumentParser(description="Exclusive cold SQLite backup including committed WAL")
    parser.add_argument("source")
    parser.add_argument("destination")
    args = parser.parse_args()
    backup_sqlite(args.source, args.destination)
    print("verified SQLite backup")
