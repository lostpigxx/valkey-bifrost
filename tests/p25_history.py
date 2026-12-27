"""Race a registered, attributed removal against publication."""
from functools import partial

from p24_history import histories, fixture
from p25_operations import begin, advance


def prepare(p, a):
    oid = b"remove-25"
    approval = begin(p, a, oid, "remove")["approval"]
    return lambda fork: advance(fork, a, oid, approval)


if __name__ == "__main__":
    fixture(partial(histories, rounds=8192, prepare=prepare, seed=2525), memory=False)
