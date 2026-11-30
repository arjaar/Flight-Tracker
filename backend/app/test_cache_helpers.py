"""Minimal self-check for radar cache / TRMNL / route helpers."""
from app.main import (
    airline_from_callsign, compass_dir, _trmnl_merge_variables, _snapshot_from_rows,
    _parse_route_payload, _parse_hexdb_route, _callsign_variants,
)


def test_airline_and_compass():
    assert airline_from_callsign("UAL123") == "United"
    assert airline_from_callsign("ZZZ9") == "ZZZ"
    assert airline_from_callsign(None) == "Other"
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


def test_parse_route():
    parsed = _parse_route_payload({
        "_airport_codes_iata": "MCT-DEL",
        "_airports": [
            {"iata": "MCT", "name": "Muscat Intl"},
            {"iata": "DEL", "name": "Indira Gandhi Intl"},
        ],
    })
    assert parsed["origin"] == "MCT"
    assert parsed["destination"] == "DEL"
    assert parsed["origin_name"] == "Muscat Intl"
    assert parsed["route"] == "MCT–DEL"


def test_hexdb_and_variants():
    assert _callsign_variants("IGO611H") == ["IGO611H", "IGO611"]
    assert _callsign_variants("AAL100") == ["AAL100"]
    parsed = _parse_hexdb_route({
        "callsign": "IGO611",
        "origin": {"icao": "VOHS", "iata": "HYD", "name": "Rajiv Gandhi International Airport"},
        "destination": {"icao": "VEVZ", "iata": "VTZ", "name": "Visakhapatnam Airport"},
    })
    assert parsed["origin"] == "HYD"
    assert parsed["destination"] == "VTZ"
    assert "Rajiv" in parsed["origin_name"]
    assert parsed["route"] == "HYD–VTZ"


def test_vertical_rate_kept():
    from app.main import normalize_aircraft
    assert normalize_aircraft({"hex": "a", "lat": 1, "lon": 1, "vertical_rate_fpm": -512})["vertical_rate_fpm"] == -512
    assert normalize_aircraft({"hex": "a", "lat": 1, "lon": 1, "baro_rate": 900})["vertical_rate_fpm"] == 900


def test_route_track_check():
    from app.main import _route_fits_track
    # IGO5121: near DEL, heading 284 (WNW) — DEL→HYD (bearing ~150) must be rejected
    assert not _route_fits_track(28.45, 77.00, 284, 17.23, 78.43)
    # PAT→DEL: near DEL heading WNW toward it — accepted
    assert _route_fits_track(28.70, 77.40, 284, 28.56, 77.10)
    assert _route_fits_track(None, None, None, 17.23, 78.43)
    # AKJ1382: near Delhi heading S (toward BLR!), but adsbdb said BOM→BLR — off corridor, reject
    assert not _route_fits_track(28.36, 76.85, 178, 13.20, 77.71, 19.09, 72.87)
    # genuine BOM→BLR mid-route accepted
    assert _route_fits_track(16.0, 75.5, 160, 13.20, 77.71, 19.09, 72.87)


def test_derive_route_latest_flight():
    from types import SimpleNamespace as R
    from app.main import _derive_route
    pts = [(28.566, 77.314, 4225), (28.569, 77.146, 1125), (28.570, 77.098, 0), (28.570, 77.098, 0),
           (28.570, 77.090, 800), (28.500, 76.900, 6000), (28.286, 76.847, 12000)]  # lands DEL, departs DEL
    r = _derive_route([R(latitude=a, longitude=b, altitude_ft=c) for a, b, c in pts])
    assert r["origin"] == "DEL" and r["destination"] is None  # not HDO from the earlier approach


def test_adsbdb_route():
    from app.main import _adsbdb_as_hexdb, _parse_hexdb_route
    ap = lambda i, la, lo: {"iata_code": i, "icao_code": "X" + i, "name": i, "latitude": la, "longitude": lo}
    r = _parse_hexdb_route(_adsbdb_as_hexdb({"response": {"flightroute": {"origin": ap("HYD", 17.2, 78.4), "destination": ap("TRV", 8.5, 76.9)}}}))
    assert r["route"] == "HYD–TRV" and r["dest_lat"] == 8.5 and r["origin_lon"] == 78.4
    assert _parse_hexdb_route(_adsbdb_as_hexdb({"response": "unknown callsign"}))["route"] is None


def test_airport_search_exact_first():
    from app.main import search_airports
    assert search_airports("PAT", 10)["airports"][0]["iata"] == "PAT"  # Patna, not PATA/US prefix hits
    assert search_airports("DEL", 10)["airports"][0]["iata"] == "DEL"


def test_nearest_airport():
    from app.main import _nearest_airport
    ap = _nearest_airport(28.5562, 77.1000)  # DEL
    assert ap is not None and ap["iata"] == "DEL"


def test_stale_filter():
    from app.main import _snapshot_from_rows
    rows = [{"hex": "a", "latitude": 28.5, "longitude": 77.1, "seen_pos_s": 3},
            {"hex": "b", "latitude": 28.5, "longitude": 77.1, "seen_pos_s": 40}]
    assert [a["hex"] for a in _snapshot_from_rows(rows, 28.5, 77.1, 50)["aircraft"]] == ["a"]


def test_radius_clamp():
    from app.main import _effective_radius_nm
    assert _effective_radius_nm(500) == 250
    assert _effective_radius_nm(50) == 50


if __name__ == "__main__":
    test_airline_and_compass()
    test_trmnl_payload()
    test_parse_route()
    test_hexdb_and_variants()
    test_vertical_rate_kept()
    test_route_track_check()
    test_adsbdb_route()
    test_airport_search_exact_first()
    test_nearest_airport()
    test_derive_route_latest_flight()
    test_radius_clamp()
    test_stale_filter()
    print("ok")
