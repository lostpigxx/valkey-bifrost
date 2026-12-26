"""Controlled interleavings for Set lifetime, locks and current reads."""
from gate import blocked
from module import Client, valkey
from p6_set import K, A, B, F
from regions import split
from stack import tikv, wait


def store_locks(pd, c):
    assert c("BR.SADD", A, F, "a") == 2
    assert c("BR.SADD", B, F) == 1
    with blocked(pd, "locking", ("BR.SUNIONSTORE", K, A, B)) as (gate, _, writer):
        assert c("BR.SADD", A, "later") == 1
        gate.resume()
        assert writer.read() == 3
    assert set(c("BR.SMEMBERS", K)) == {F, b"a", b"later"}
    assert c("BR.PEXPIRE", B, 3000) == 1
    with blocked(pd, "set_output", ("BR.SDIFFSTORE", K, A, B)) as (gate, _, writer):
        assert c("BR.PTTL", B) > 0
        assert F in c("BR.SMEMBERS", K)
        wait(lambda: c("BR.TYPE", B) == "none")
        gate.resume()
        assert writer.read() == 3
    assert set(c("BR.SMEMBERS", K)) == {F, b"a", b"later"}
    assert c("BR.DEL", K) == c("BR.DEL", A) == 1
    print("Set current read and expiry during output locking passed", flush=True)


if __name__ == "__main__":
    with tikv() as endpoint:
        separated = split(endpoint)
        with valkey(f"pd_endpoints={endpoint}", "cache_entries=32") as port, Client(port) as client:
            store_locks(endpoint, client)
        assert separated()
