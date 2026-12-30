"""Static String capacity model for docs/p4-capacity.md. No storage, keys or clients."""
from dataclasses import dataclass
from math import expm1, log1p

# src/record.rs, src/protocol.rs and src/storage/archive/shards.rs at 461073f.
SLOTS = 1 << 14
STRIPES = 256
MIB = 1 << 20
ROWS = 1 << 20
BYTES = 512 * MIB


def occupied(buckets, names):
    """Rounded mean under independent uniform assignment, not a hash simulation."""
    return round(-buckets * expm1(names * log1p(-1 / buckets)))


def name_limit(key_bytes):
    if not 0 <= key_bytes <= 4096:
        raise ValueError("invalid key length")
    return 256 ** key_bytes


@dataclass(frozen=True)
class Estimate:
    roots: int
    stripes: int
    payload: int
    data: int
    authority: int
    watermarks: int
    rows: int

    @property
    def logical(self):
        return self.data + self.authority + self.watermarks

    @property
    def archive(self):
        return 16 + self.data + self.authority + 8 * self.rows

    @property
    def excess(self):
        return max(0, self.rows - ROWS), max(0, self.archive - BYTES)

    @property
    def min_parts(self):
        # Necessary only. The exporter must also preserve each row and its order.
        body = 4 * MIB - 32
        return max((self.rows + 8191) // 8192, (self.archive - 16 + body - 1) // body)


def estimate(n, *, written=None, key_bytes=9, value_bytes=256, layout=None):
    """Fresh SET-only namespace with deletions/sweeps, no restore or handoff.

    n counts stored Strings (including unswept expirations). written counts
    distinct names ever written. layout optionally supplies actual root/stripe counts.
    """
    h = n if written is None else written
    if not 0 <= n <= h or not 0 <= value_bytes <= MIB:
        raise ValueError("invalid key count or String size")
    if h > name_limit(key_bytes):
        raise ValueError("too many distinct names for this key length")
    if layout is None:
        s, t = occupied(SLOTS, h), occupied(SLOTS * STRIPES, h)
    else:
        s, t = layout
    if not (int(h > 0) <= s <= SLOTS and s <= t <= min(h, s * STRIPES)):
        raise ValueError("inconsistent root and stripe counts")
    return Estimate(s, t, n * value_bytes, n * (key_bytes + value_bytes + 11),
                    19 * s + 28 * t, h * (key_bytes + 11), n + s + t)


def last_fit(*, key_bytes=9, value_bytes=256):
    """Last fresh uniform estimate within both aggregate limits."""
    lo, hi = 0, min(ROWS, name_limit(key_bytes))
    while lo < hi:
        mid = (lo + hi + 1) // 2
        e = estimate(mid, key_bytes=key_bytes, value_bytes=value_bytes)
        if e.excess == (0, 0):
            lo = mid
        else:
            hi = mid - 1
    return lo


def report(label, n, **params):
    e = estimate(n, **params)
    sizes = (e.payload, e.data, e.authority, e.watermarks, e.logical, e.archive)
    print(label, n, e.roots, e.stripes, e.rows, *(f"{x / MIB:.2f}" for x in sizes),
          *e.excess, e.min_parts)


if __name__ == "__main__":
    print("scenario N S T rows payload_MiB data_MiB auth_MiB marks_MiB logical_MiB "
          "archive_MiB excess_rows excess_bytes min_parts")
    for count in (1_000_000, 10_000_000, 100_000_000):
        report("uniform", count)
    report("P3.5", 1_000_000, layout=(16_384, 32_768))
    report("one-slot", 1_000_000, layout=(1, 256))
    report("churn", 100_000, written=10_000_000)
    print("key_bytes value_bytes last_fit next_excess_rows next_excess_bytes")
    for k, v in ((9, 32), (9, 256), (64, 256), (9, 1024), (9, 4096)):
        limit = last_fit(key_bytes=k, value_bytes=v)
        print(k, v, limit, *estimate(limit + 1, key_bytes=k, value_bytes=v).excess)
