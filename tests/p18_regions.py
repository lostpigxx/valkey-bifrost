"""PD may expose the new cut while the lower half still has no route."""
from regions import BOUNDARY, split_ready, request_split


if __name__ == "__main__":
    lower = dict(start_key="", end_key=BOUNDARY, leader={"store_id": 1})
    upper = dict(start_key=BOUNDARY, end_key="72", leader={"store_id": 2})
    assert split_ready([upper, lower])
    for ranges in ([], [upper], [lower], [dict(lower, leader={}), upper],
                   [lower, dict(upper, leader=None)], [dict(lower, start_key="0110"), upper],
                   [dict(lower, end_key=""), upper], [lower, dict(upper, end_key="03")]):
        assert not split_ready(ranges)
    calls = []

    def lost_response(path, body):
        calls.append((path, body))
        raise TimeoutError("simulated lost PD response")

    snapshots = iter([[upper], [lower, upper]])
    request_split(lost_response, lambda: split_ready(next(snapshots)))
    assert calls == [("regions/split", {"split_keys": [BOUNDARY]})]
    print("PD partial routes and missing leaders rejected, ambiguous split issued once")
