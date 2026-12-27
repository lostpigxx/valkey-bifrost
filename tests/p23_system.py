"""Real, independent TiKV deployments for system-wide campaigns."""
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from gate import crash
from p16_model import Session
from p19_ledger import Authority, probe, Control, SQLiteInbox
from p21_stream import Stream, PEOPLE
from bifrost_p20 import ProtectedQueue
from regions import split, assert_boundary
from stack import tikv


class Endpoint:
    """A test transport. Replacing the endpoint never sends a command."""
    def __init__(self, stack, pd):
        self.pd = pd
        self.owner = stack
        self.kills = 0
        self.start()

    def start(self):
        self.scope = self.owner.enter_context(ExitStack())
        self.port,self.proc = self.scope.enter_context(valkey(
            f"pd_endpoints={self.pd}", "cache_entries=64", with_process=True))
        self.raw = self.scope.enter_context(Raw(self.port))

    def restart(self):
        crash(self.proc)
        self.scope.close()
        self.kills += 1
        self.start()

    def __call__(self,*args):
        return self.raw(*args)


@contextmanager
def system():
    with TemporaryDirectory(prefix="p23-") as folder, tikv() as db, tikv() as control:
        for pd in (db,control):
            split(pd)
        with ExitStack() as stack:
            data = [Endpoint(stack,db) for _ in range(2)]
            logs = [Endpoint(stack,control) for _ in range(2)]
            loc = probe(Session(Path(folder)/"probe",logs[0]),b"deployment")
            yield Path(folder),data,logs,loc
        for pd in (db,control):
            assert_boundary(pd)


def flows(root, data, logs, location, tag, *, create=False, reverse=False, sqlite=None):
    result = []
    for i, consumer in enumerate((b"producer",*PEOPLE)):
        key = tag+bytes([0,i])
        folder = root/key.hex()
        folder.mkdir(exist_ok=True)
        j = (i+int(reverse))%2
        log = Authority(Session(folder/"control",logs[j]),key,location)
        src = ProtectedQueue(Session(folder/"source",data[j]),b"s"+key)
        if i==2:
            dst = SQLiteInbox(sqlite if sqlite is not None else folder/"external",b"t"+key)
        else:
            dst = ProtectedQueue(Session(folder/"target",data[1-j]),b"t"+key)
        c = Control(log,src,dst,source=b"store",consumer=consumer)
        if create:
            c.provision()
        result.append(c)
    if create:
        Stream.enroll(result[0],result[1:])
    return result
