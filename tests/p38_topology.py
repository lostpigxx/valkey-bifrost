"""Disposable three-PD / three-TiKV deployments, with private advertised loopback links."""
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import json
from select import select
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
from threading import Lock, Thread
import time
import urllib.request

from p33_partition import frontend, stopped, business, replicated
from regions import local_api, split
from stack import HOST, ports, server, tikv_server, healthy, wait


class Forward(BaseRequestHandler):
    def handle(self):
        link = self.server
        with link.lock:
            epoch = link.epoch
        try:
            with socket.create_connection(link.target, timeout=3) as remote:
                self.request.settimeout(3)
                for stream in (remote, self.request):
                    stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                while True:
                    readable = select([self.request, remote], [], [], 0.1)[0]
                    with link.lock:
                        if link.done or epoch != link.epoch:
                            return
                    for src in readable:
                        data = src.recv(65536)
                        if not data:
                            return
                        outward = src is remote
                        with link.lock:
                            if epoch != link.epoch:
                                return
                            if link.blocked in ("both", "reply" if outward else "request"):
                                link.drops += len(data)
                                continue
                        (self.request if outward else remote).sendall(data)
        except OSError:
            return


class Link(ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, target):
        super().__init__((HOST, port), Forward)
        self.lock = Lock()
        self.target = HOST, target
        self.epoch, self.drops, self.blocked, self.done = 0, 0, None, False
        self.thread = Thread(target=self.serve_forever, args=(0.05,), daemon=True)
        self.thread.start()

    def close(self):
        with self.lock:
            self.done = True
        self.shutdown()
        self.server_close()
        self.thread.join(timeout=5)

    def set(self, direction):
        with self.lock:
            self.blocked = direction
            if direction is None:
                # Never splice a stream after dropping part of its byte sequence.
                self.epoch += 1


@dataclass
class Group:
    addresses: dict
    processes: dict
    nodes: dict
    links: dict
    api: object

    @property
    def pd(self):
        return ",".join(self.addresses.values())

    def leader(self, exclude=()):
        active = [addr for name, addr in self.addresses.items() if name not in exclude]
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        votes = set()
        for addr in active:
            with opener.open(f"http://{addr}/pd/api/v1/leader", timeout=2) as resp:
                member = json.load(resp)
                if not member or not member.get("name"):
                    return None
                votes.add(member["name"])
        if len(votes) == 1:
            winner = votes.pop()
            if winner not in exclude and winner in self.processes:
                return winner

    @contextmanager
    def elect(self):
        previous = self.leader()
        assert previous
        with stopped([self.processes[previous]]):
            wait(lambda: self.leader([previous]), timeout=90)
            current = self.leader([previous])
            assert current != previous
            yield previous, current
        wait(self.leader, timeout=100)

    @contextmanager
    def no_pd_majority(self):
        leader = self.leader()
        other = next(k for k in self.processes if k != leader)
        with stopped([self.processes[leader], self.processes[other]]):
            # Let any outstanding leader lease elapse before probing fresh requests.
            time.sleep(6)
            yield
        wait(self.leader, timeout=100)

    @contextmanager
    def partition(self, direction, which=None):
        links = [self.links[k] for k in (which or self.links)]
        before = sum(link.drops for link in links)
        try:
            for link in links:
                link.set(direction)
            yield
            assert sum(link.drops for link in links) > before
        finally:
            for link in links:
                link.set(None)
        self.healthy()

    def healthy(self):
        wait(lambda: replicated(business(self.api), self.nodes), timeout=120)


@contextmanager
def deployment(label):
    allocated = ports(15)
    names = [f"{label}{i}" for i in range(3)]
    addresses = dict(zip(names, (f"{HOST}:{p}" for p in allocated[:3]), strict=True))
    peers = dict(zip(names, (f"http://{HOST}:{p}" for p in allocated[3:6]), strict=True))
    initial = ",".join(f"{name}={url}" for name, url in peers.items())
    with ExitStack() as stack:
        group = Group(addresses, {}, {}, {}, local_api(addresses[names[0]]))
        for name in names:
            group.processes[name] = stack.enter_context(server([
                "pd-server", f"--name={name}", f"--client-urls=http://{addresses[name]}",
                f"--peer-urls={peers[name]}", f"--initial-cluster={initial}",
                "--data-dir=data", "--log-level=warn"]))
        wait(group.leader, timeout=90)
        assert len(group.api("members")["members"]) == 3
        group.api("config", {"max-replicas":3, "merge-schedule-limit":0})
        stores = {}
        for port, status, advertised in zip(allocated[6::3], allocated[7::3], allocated[8::3], strict=True):
            link = Link(advertised, port)
            stack.callback(link.close)
            address = f"{HOST}:{advertised}"
            process = stack.enter_context(tikv_server(
                f"--pd={group.pd}", f"--addr={HOST}:{port}", f"--advertise-addr={address}",
                f"--status-addr={HOST}:{status}", "--data-dir=data", "--log-level=warn",
                fixed_layout=True))
            wait(lambda: healthy(f"http://{HOST}:{status}/status"), process)
            stores[address] = process, link
        wait(lambda: group.api("stores")["count"] == 3)
        for row in group.api("stores")["stores"]:
            store = row["store"]
            group.nodes[store["id"]], group.links[store["id"]] = stores[store["address"]]
        assert len(group.nodes) == 3
        group.healthy()
        separated = split(addresses[names[0]], replicas=3)
        wait(lambda: separated() and len(business(group.api)) == 2, timeout=90)
        group.healthy()
        print("P38 topology", label, group.pd, "leader", group.leader(), "voters", *sorted(group.nodes))
        yield group
        group.healthy()


def probe(group, c, label):
    k = b"{probe}pd"
    assert c("BR.SET", k, label) == "OK"
    with group.elect() as (old, new):
        wait(lambda: c("BR.GET", k) == label.encode(), timeout=60)
        print("P38 election", label, old, new)
    with group.no_pd_majority():
        reply = c("BR.GET", k)
        assert reply.startswith("-ERR storage"), reply
    wait(lambda: c("BR.GET", k) == label.encode(), timeout=90)
    print("P38 PD majority", label, "unavailable then restored")


if __name__ == "__main__":
    with deployment("probe") as group, ExitStack() as stack:
        c = frontend(stack, group.pd)
        probe(group, c, "probe")
        for direction in ("reply", "request", "both"):
            with group.partition(direction):
                assert c("BR.GET", "{probe}pd").startswith("-ERR storage")
            wait(lambda: c("BR.GET", "{probe}pd") == b"probe", timeout=120)
            print("P38 traffic restored", direction)
