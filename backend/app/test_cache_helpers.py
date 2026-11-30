"""Minimal self-check for radar cache / TRMNL helpers."""
from app.main import (
    airline_from_callsign, compass_dir, _trmnl_merge_variables, _snapshot_from_rows,
)


def test_airline_and_compass():
    assert airline_from_callsign("UAL123") == "United"
    assert airline_from_callsign("ZZZ9") == "ZZZ"
    assert airline_from_callsign(None) == "Other"
    # Roughly north of origin
    assert compass_dir(0, 0, 1, 0) == "N"
    assert compass_dir(0, 0, 0, 1) == "E"


def test_trmnl_payload():
    snap = _snapshot_from_rows(
        [{"hex": "abc123", "flight": "UAL1", "lat": 28.6, "lon": 77.2, "alt_baro": 10000, "gs": 400, "track": 90, "t": "B738"}],
        28.55, 77.10, 50, "home",
    )
    assert snap["count"] == 1
    mv = _trmnl_merge_variables(snap)
    assert mv["aircraft_count"] == 1
    assert mv["flights"][0]["airline"] == "United"
    assert "direction" in mv["flights"][0]


if __name__ == "__main__":
    test_airline_and_compass()
    test_trmnl_payload()
    print("ok")
