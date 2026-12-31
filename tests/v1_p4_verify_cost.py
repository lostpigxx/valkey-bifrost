"""Static estimates for docs/p4-bounded-verify.md. No key generation or clients."""
from v1_p4_capacity import MIB, SLOTS, STRIPES, estimate

PAGE_ROWS = 8
PART_BYTES = 4 * MIB
PART_ROWS = 8192
PARTS = 512
MAX_KEY = 4096
GIB = 1024 * MIB


def compare(n, *, written=None):
    """Equal, fresh String images. History may include deletions, but no restores."""
    h = n if written is None else written
    e = estimate(n, written=h)
    two_maps = 2 * (e.authority + e.data)
    # Each visited raw KV is also cloned into the long-lived Snapshot buffer.
    pages = (e.rows + h + PAGE_ROWS - 1) // PAGE_ROWS + 1  # final empty scan
    return e.rows, two_maps, two_maps + e.logical, pages


def file_buffers():
    """Selected packed buffers in the proposed indexed file validator, in bytes."""
    return {
        "manifest": 64 + 32 * PARTS,
        "roots_and_revisions": SLOTS * (16 + 8 * STRIPES),
        "header_index": PARTS * (2 + 2 + 3 + MAX_KEY),  # part, length, last 04 key
        "parts": 4 * PART_BYTES,  # 05, 06, 07 and one header lookup
        "zset": 1024 * (8 + 2 + 1024),  # score, length, member
    }


if __name__ == "__main__":
    print("stored written portable_rows two_maps_MiB with_cache_MiB min_scan_calls")
    for n, h in [(100_000, 100_000), (0, 1_000_000), (1_000_000, 1_000_000),
                 (10_000_000, 10_000_000), (100_000_000, 100_000_000)]:
        rows, maps, cached, calls = compare(n, written=h)
        print(n, h, rows, f"{maps / MIB:.2f}", f"{cached / MIB:.2f}", calls)

    buffers = file_buffers()
    print("file_buffers_bytes", buffers, "subtotal_MiB", f"{sum(buffers.values()) / MIB:.2f}")
    # Compare repeated uncached lookups with external merge scratch space.
    # A pure 04 part of short names hits the row limit before the byte limit.
    k = 9
    header_part = min(PART_BYTES, 32 + PART_ROWS * (8 + 3 + k + 25))
    print("groups lookup_max_GiB lookup_pure04_K9_GiB merge_K9_MiB")
    for groups in (10_000, 100_000, 1_000_000):
        print(groups, f"{groups * PART_BYTES / GIB:.2f}", f"{groups * header_part / GIB:.2f}",
              f"{2 * groups * (k + 21) / MIB:.2f}")
