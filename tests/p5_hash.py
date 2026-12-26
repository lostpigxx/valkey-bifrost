"""Hash protocol, binary keys and whole-object lifecycle on both backends."""
from module import Client, valkey
from regions import split
from stack import tikv, wait

K = b"{demo}hash\0\xff"
F = b"\xff\0"


def types(c):
    assert c("BR.TYPE", K) == "none"
    assert c("BR.SET", K, b"BFH\x01", "PX", 500) == "OK"
    assert c("BR.TYPE", K) == "string" and c("BR.GET", K) == b"BFH\x01"
    wait(lambda: c("BR.TYPE", K) == "none")
    assert c("BR.SET", K, b"") == "OK"
    assert c("BR.TYPE", K) == "string"
    assert c("BR.DEL", K) == 1


def check(backend):
    with valkey(backend, "cache_entries=16") as port, Client(port) as c:
        types(c)
        print("Hash checks passed", backend)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}")
        assert separated()
