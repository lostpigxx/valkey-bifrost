"""Offline reclamation of redundant P22 segment copies only. Never trim logical history."""
from hashlib import sha256
from pathlib import Path
import json
import os
import stat

from bifrost_archive import _validate, connect
from bifrost_control import pack
from bifrost_dataset import Isolated
from bifrost_segments import filename, read, HEADER, MAGIC, _open
from bifrost_transfer import _verify


def _pins(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='hold27'").fetchone():
        return {}
    return {name:json.loads(raw) for name,raw in db.execute("SELECT name,refs FROM hold27")}


def _review(log, db, h, tip, history, trusted, keep, action, name):
    if h.tip.hex()!=tip or type(keep) is not int or not 1<=keep<=h.count:
        raise Isolated("stale tip or invalid retention window")
    rows = list(log._rows(db,h.segments))
    if len(history)!=len(rows) or any(pack(s)!=r[2] for s,r in zip(history,rows)):
        raise Isolated("backup must contain the entire current history")
    current = sorted(seal.hex() for _,_,seal in h.segments)
    pins = _pins(db)
    revision = None
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='epoch27'").fetchone():
        (revision,), = db.execute("SELECT nonce FROM epoch27").fetchall()
    pinned = {item for values in pins.values() for item in values}
    if action=="hold":
        if not current or not name or name in pins:
            raise Isolated("expected a new hold on an archived layout")
    elif action=="release":
        if name not in pins:
            raise Isolated("unknown hold")
    elif action!="collect" or name is not None:
        raise ValueError("unknown retention action")

    inventory, candidates = {}, []
    for path in log.directory.glob("*.bf22"):
        try:
            seal = bytes.fromhex(path.stem)
        except ValueError as exc:
            raise Isolated("unrecognized segment") from exc
        st = path.lstat()
        if path!=filename(log.directory,seal) or not stat.S_ISREG(st.st_mode) or st.st_nlink!=1:
            raise Isolated("expected an exclusive regular segment")
        with _open(path) as f:
            header = f.read(HEADER.size)
        if len(header)!=HEADER.size:
            raise Isolated("short header")
        magic, first, stop, prev = HEADER.unpack(header)
        if magic!=MAGIC or not 0<=first<stop<=h.count or prev!=rows[first][1]:
            raise Isolated("foreign history")
        if list(read(log.directory,seal,first,stop,prev))!=rows[first:stop]:
            raise Isolated("unmatched historical bytes")
        inventory[path.stem] = [first,stop,st.st_dev,st.st_ino,st.st_size,st.st_ctime_ns]
        if (action=="collect" and stop<=h.count-keep and path.stem not in current
                and path.stem not in pinned):
            candidates.append(path.stem)
    if not pinned.issubset(inventory) or not set(current).issubset(inventory):
        raise Isolated("missing referenced segment")
    locations = [[s.st_dev,s.st_ino] for s in (f.stat() for f in log.files)]
    review = dict(revision=revision,action=action, name=name, tip=tip, layout=h.layout, locations=locations,
                  backup=trusted, keep=keep, active=current, holds=pins, files=inventory,
                  remove=sorted(candidates))
    return dict(review,approval=sha256(pack(review)).hexdigest())


def retention(control, backup, trusted, *, keep=1, action="collect", name=None, approval=None):
    """Pin an active layout before copying a DB. Release only after retiring that backup."""
    tip = _validate(control)
    log = control.log
    history = _verify(control, Path(backup), trusted)
    with log._transaction(write=approval is not None) as (db,h):
        result = _review(log,db,h,tip,history,trusted,keep,action,name)
        if approval is None:
            return result
        if approval!=result["approval"]:
            raise Isolated("different retention plan")
        if action=="hold":
            db.execute("CREATE TABLE IF NOT EXISTS hold27(name TEXT PRIMARY KEY, refs BLOB NOT NULL)")
            db.execute("INSERT INTO hold27 VALUES(?,?)",(name,pack(result["active"])))
        elif action=="release":
            db.execute("DELETE FROM hold27 WHERE name=?",(name,))
        else:
            directory = os.open(log.directory,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
            try:
                for item in result["remove"]:
                    file = item+".bf22"
                    obs = os.stat(file,dir_fd=directory,follow_symlinks=False)
                    if (obs.st_nlink!=1 or not stat.S_ISREG(obs.st_mode) or
                            [obs.st_dev,obs.st_ino,obs.st_size,obs.st_ctime_ns]!=result["files"][item][2:]):
                        raise Isolated("segment changed")
                    os.unlink(file,dir_fd=directory)
                os.fsync(directory)
            finally:
                os.close(directory)
        db.execute("CREATE TABLE IF NOT EXISTS epoch27(nonce TEXT NOT NULL)")
        db.execute("DELETE FROM epoch27")
        db.execute("INSERT INTO epoch27 VALUES(?)",(os.urandom(16).hex(),))
        if log._checked(db)!=h:
            raise Isolated("logical layout changed")
        return dict(action=action,removed=result["remove"],holds=_pins(db),tip=tip)


def main():
    from argparse import ArgumentParser
    import sys
    parser = ArgumentParser(description=__doc__)
    for field in ("config","directory","backup","trusted"):
        parser.add_argument(field)
    parser.add_argument("action", choices=("hold","release","collect"))
    parser.add_argument("--name")
    parser.add_argument("--keep",type=int,default=1)
    parser.add_argument("--approval")
    args = parser.parse_args()
    try:
        c = connect(args.config,args.directory)
        print(json.dumps(retention(c,args.backup,args.trusted,keep=args.keep,action=args.action,
                                   name=args.name,approval=args.approval),sort_keys=True))
    except Exception as exc:
        print(json.dumps(dict(error=type(exc).__name__)),file=sys.stderr)
        return 2
    return 0


if __name__=="__main__":
    raise SystemExit(main())
