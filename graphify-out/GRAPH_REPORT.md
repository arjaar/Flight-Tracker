# Graph Report - Flight-Tracker  (2026-11-30)

## Corpus Check
- 4 files · ~13,274 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 3 file(s) not represented in the graph (top: (none) 2, .example 1)

## Summary
- 232 nodes · 403 edges · 10 communities
- Extraction: 100% EXTRACTED · 0% INFERRED · 0% AMBIGUOUS · INFERRED: 1 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `a6152312`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- main.py
- environment
- fetch_json
- get
- test_cache_helpers.py
- Home Flight Radar
- freeflight
- _query_aircraft_for_loc
- _nearest_airport
- backend

## God Nodes (most connected - your core abstractions)
1. `environment` - 15 edges
2. `now_utc()` - 14 edges
3. `_snapshot_from_rows()` - 14 edges
4. `fetch_json()` - 12 edges
5. `collector()` - 12 edges
6. `Home Flight Radar` - 11 edges
7. `normalize_aircraft()` - 10 edges
8. `aircraft_near_airport()` - 10 edges
9. `nearby_me()` - 9 edges
10. `backend` - 9 edges

## Surprising Connections (you probably didn't know these)
- `test_vertical_rate_kept()` --calls--> `normalize_aircraft()`  [EXTRACTED]
  backend/app/test_cache_helpers.py → backend/app/main.py
- `test_radius_clamp()` --calls--> `_effective_radius_nm()`  [EXTRACTED]
  backend/app/test_cache_helpers.py → backend/app/main.py
- `test_stale_filter()` --calls--> `_snapshot_from_rows()`  [EXTRACTED]
  backend/app/test_cache_helpers.py → backend/app/main.py
- `test_parse_route()` --calls--> `_parse_route_payload()`  [EXTRACTED]
  backend/app/test_cache_helpers.py → backend/app/main.py
- `test_route_track_check()` --calls--> `_route_fits_track()`  [EXTRACTED]
  backend/app/test_cache_helpers.py → backend/app/main.py

## Import Cycles
- None detected.

## Communities (10 total, 0 thin omitted)

### Community 0 - "main.py"
Cohesion: 0.06
Nodes (20): add_airport(), add_location(), Aircraft, Airport, AirportIn, AirportUpdate, AlertEvent, Base (+12 more)

### Community 1 - "environment"
Cohesion: 0.11
Nodes (19): environment, DATABASE_URL, EINK_HEIGHT, EINK_RADIUS_NM, EINK_RENDER_SECONDS, EINK_WIDTH, FREEFLIGHT_URL, LOCAL_POLL_SECONDS (+11 more)

### Community 2 - "fetch_json"
Cohesion: 0.15
Nodes (14): aircraft_live(), aircraft_near_airport(), _effective_radius_nm(), fetch_json(), _get_nearby_cache(), _lookup_airport_local(), nearby(), _nearby_key() (+6 more)

### Community 3 - "get"
Cohesion: 0.12
Nodes (13): aircraft_photo(), aircraft_photo_file(), color_image(), eink_image(), _ensure_images(), get_airports(), get_alerts(), get_favorites() (+5 more)

### Community 4 - "test_cache_helpers.py"
Cohesion: 0.12
Nodes (22): aircraft_history(), airline_from_callsign(), collector(), compass_dir(), finite_number(), _fresh(), health(), normalize_aircraft() (+14 more)

### Community 5 - "Home Flight Radar"
Cohesion: 0.10
Nodes (20): 10. Notes / limitations, 1. Prerequisites, 2. Quick start (Linux, macOS, Windows), 3. Open the interfaces, 4. Browser UI quick-start, 4a. Add a home location (Local radar), 4b. Near-Me mode, 4c. Airport mode (+12 more)

### Community 6 - "freeflight"
Cohesion: 0.07
Nodes (27): FREEFLIGHT_CACHE_TTL, FREEFLIGHT_OPENSKY, FREEFLIGHT_PHOTOS, FREEFLIGHT_PROVIDERS, driver, name, container_name, environment (+19 more)

### Community 7 - "_query_aircraft_for_loc"
Cohesion: 0.16
Nodes (10): bearing_deg(), haversine_nm(), _load_font(), _query_aircraft_for_loc(), render_color_eink(), render_eink(), render_eink_mono(), _route_fits_track() (+2 more)

### Community 8 - "_nearest_airport"
Cohesion: 0.12
Nodes (11): aircraft_route(), _callsign_variants(), _ensure_airport_index(), _lookup_route(), _nearest_airport(), _parse_hexdb_route(), search_airports(), _track_route() (+3 more)

### Community 9 - "backend"
Cohesion: 0.17
Nodes (12): build, container_name, depends_on, networks, ports, restart, volumes, freeflight (+4 more)

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `services` connect `freeflight` to `backend`?**
  _High betweenness centrality (0.036) - this node is a cross-community bridge._
- **Should `main.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06205673758865248 - nodes in this community are weakly interconnected._
- **Why does `backend` connect `backend` to `environment`, `freeflight`?**
  _High betweenness centrality (0.033) - this node is a cross-community bridge._
- **Should `environment` be split into smaller, more focused modules?**
  _Cohesion score 0.10526315789473684 - nodes in this community are weakly interconnected._
- **Why does `environment` connect `environment` to `backend`?**
  _High betweenness centrality (0.027) - this node is a cross-community bridge._
- **Should `fetch_json` be split into smaller, more focused modules?**
  _Cohesion score 0.14761904761904762 - nodes in this community are weakly interconnected._
- **Should `get` be split into smaller, more focused modules?**
  _Cohesion score 0.11578947368421053 - nodes in this community are weakly interconnected._