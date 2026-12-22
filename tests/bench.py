"""Local measurements, not a production capacity estimate. Run via stack.py."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from time import perf_counter

from module import Client, PD, valkey


def read_test(capacity, clients, count):
    value = b"x" * 256
    with valkey(f"pd_endpoints={PD}", f"cache_entries={capacity}") as port, Client(port) as ctrl:
        assert ctrl("BR.SET", "bench", value) == "OK"
        assert ctrl("BR.GET", "bench") == value

        def reader(n):
            with Client(port) as c:
                times = []
                for _ in range(n):
                    start = perf_counter()
                    assert c("BR.GET", "bench") == value
                    times.append((perf_counter() - start) * 1000)
                return times

        with ThreadPoolExecutor(clients) as pool:
            start = perf_counter()
            times = sorted(x for batch in pool.map(reader, [count] * clients) for x in batch)
            elapsed = perf_counter() - start
        stats = ctrl.stats()
        assert stats["bifrost_cache_hits"] == (len(times) if capacity else 0)
        print(f"cache={capacity}, n={len(times)}, {len(times)/elapsed:.0f} reads/s, "
              f"p99={times[ceil(.99 * len(times))-1]:.3f} ms", flush=True)
        assert ctrl("BR.DEL", "bench") == 1
        assert ctrl("BR.GET", "bench") is None


def counter(clients, count):
    with valkey(f"pd_endpoints={PD}") as port, Client(port) as ctrl:
        assert ctrl("BR.SET", "counter", 0) == "OK"

        def writer(n):
            with Client(port) as c:
                result = []
                for _ in range(n):
                    value = c("BR.INCRBY", "counter", 1)
                    assert isinstance(value, int), value
                    result.append(value)
                return result

        with ThreadPoolExecutor(clients) as pool:
            start = perf_counter()
            values = sorted(v for batch in pool.map(writer, [count]*clients) for v in batch)
            elapsed = perf_counter() - start
        n = clients * count
        assert values == list(range(1, n+1))
        assert ctrl("BR.GET", "counter") == str(n).encode()
        print(f"{clients} x {count} increments, verified 1..{n}, {n/elapsed:.0f} writes/s", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--counter", action="store_true")
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--count", type=int, default=500)
    args = parser.parse_args()
    assert PD and args.clients > 0 and args.count > 0
    if args.counter:
        counter(args.clients, args.count)
    else:
        for size in (0, 128):
            read_test(size, args.clients, args.count)
