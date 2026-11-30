# Home Flight Radar

A self-hosted, cross-platform (Linux, macOS, Windows) ADS-B flight tracker built on:

| Component | Role |
|---|---|
| **FreeFlight API** | Live ADS-B aggregation (ADSB.lol, airplanes.live, ADSB.fi, OpenSky) |
| **FastAPI backend** | Locations, airports, collection, history, alerts, e-ink rendering |
| **PostgreSQL** | Persistent observations, up to `RETENTION_DAYS` |
| **Leaflet / OSM** | Browser UI with real-time map |
| **E-ink images** | Three rendered PNGs: monochrome 1200×1600, TRMNL OG 800×480 B&W, Seeed E1004 color 1200×1600 |

---

## 1. Prerequisites

- Docker Desktop (Windows / macOS) or Docker Engine + Compose plugin (Linux)

---

## 2. Quick start (Linux, macOS, Windows)

Clone the repository and start all services (FreeFlight, PostgreSQL, Backend) with one command:

```bash
git clone https://github.com/arjaar/Flight-Tracker.git
cd Flight-Tracker
docker compose up -d --build
```

**Updating:** `git pull && docker compose up -d`. The backend image is rebuilt on every `up` (`pull_policy: build`), so it is never stale. If your Compose ignores that setting (old version), use `docker compose up -d --build`.

Watch startup logs:

```bash
docker compose logs -f backend
```

### Optional: customize password, ports, or LAN IP

By default, the stack binds `0.0.0.0` (accessible via `localhost` and your machine's LAN IP) with a default dev database password. For a persistent LAN deployment:

```bash
# Linux / macOS:
cp .env.example .env

# Windows PowerShell:
Copy-Item .env.example .env
```

Edit `.env` to set a strong `POSTGRES_PASSWORD`, and optionally `BIND_IP` (e.g. `192.168.50.5`), `FREEFLIGHT_PORT`, or `BACKEND_PORT`. Then restart:

```bash
docker compose up -d --build
```

---

## 3. Open the interfaces

Replace `localhost` with your server's LAN IP if accessing from another device on your network:

| URL | Purpose |
|---|---|
| `http://localhost:8011/` | Custom dashboard (browser client) |
| `http://localhost:8011/docs` | Interactive API docs (Swagger UI) |
| `http://localhost:8011/health` | Health check |
| `http://localhost:8010/` | FreeFlight live map |
| `http://localhost:8010/docs` | FreeFlight API docs |

---

## 4. Browser UI quick-start

### 4a. Add a home location (Local radar)

1. Open the dashboard → **Locations** tab.
2. Enter a name, latitude/longitude (or click the map), and radius.
3. Tick **Use as E-ink primary location**.
4. Click **Save location**.
5. Press **Local** in the top nav to switch to local mode.

> **Tip:** Click **📡 Use my location** to auto-fill coordinates from your device.

### 4b. Near-Me mode

Click **🎯 Near Me** in the top nav. The app will:
1. Try the browser **Geolocation API** (GPS/Wi-Fi, most accurate).
2. Fall back to an IP-geolocation lookup if denied.

Adjust the **radius slider** (10–500 NM) and click **🔄 Refresh**.

### 4c. Airport mode

Click **🛫 Airport** in the top nav.

- Type any **ICAO** (4-letter, e.g. `VIDP`) or **IATA** (3-letter, e.g. `DEL`) code.
- Adjust the radius slider.
- Click **🛬 Fetch aircraft**.

The backend resolves the airport's coordinates via FreeFlight.  
You can also **save airports** in the **Airports** tab for persistent background polling and one-click access.

### 4d. Airports tab (saved airports)

| Field | Notes |
|---|---|
| ICAO/IATA code | Required. FreeFlight resolves coords automatically. |
| Lat / Lon | Optional override if auto-resolution fails. |
| Radius (NM) | Configurable 10–500 NM, editable per-airport inline. |
| Enable/Disable | Toggle background polling without deleting the airport. |

Saved and enabled airports are polled every 30 seconds alongside your named locations.

---

## 5. E-ink devices

### 5a. TRMNL OG (800×480 e-paper)

**BYOD / image URL:**
```
http://<HOST_IP>:8011/api/eink/trmnl.png
```

**Private plugin (JSON poller, aviation-monitor shape):**
```
http://<HOST_IP>:8011/api/trmnl.json
```
Paste `trmnl/Full.html` into the TRMNL plugin Markup field. Recommended poll: **5–10 minutes**.

PNG layout (1-bit): closest-flight hero (callsign, airline, distance, direction) + next-4 list + alt/spd/hdg footer.

### 5b. Seeed E1004 / color e-paper (1200×1600, 5-color)

Image endpoint:
```
http://<HOST_IP>:8011/api/eink/color.png
```

5-color palette: black, white, red, yellow, green.  
- **Green dot** = airborne  
- **Yellow dot** = on ground  
- **Red dot** = military  
- Callsign labels for nearest aircraft  
- Full table with registration, type, distance, altitude, speed, heading

### 5c. Monochrome fallback (1200×1600)

```
http://<HOST_IP>:8011/api/eink/current.png
```

### 5d. Manual render

```bash
curl -X POST http://localhost:8011/api/eink/render
```

Or use the **E-Ink** tab in the browser UI → **🖥 Render all images now**.

---

## 6. Data collection

| What | How often | Details |
|---|---|---|
| Each saved location | Every 30 s | All aircraft within that location's radius |
| Each enabled airport | Every 30 s | All aircraft within that airport's radius |
| Worldwide favourites | Every 15 min | FreeFlight cached world snapshot, favourites only |
| E-ink render | After each local poll | Primary location (or first saved location) |
| Prune old data | Hourly | Observations & alerts older than `RETENTION_DAYS` (default 7) |

---

## 7. API reference (key endpoints)

| Method | Path | Description |
|---|---|---|
| GET | `/api/radar/world` | Global snapshot (memory-cached ~45s) |
| GET | `/api/radar/local` | Instant local radar from collector cache |
| GET | `/api/radar/nearby?lat=&lon=&radius_nm=` | Nearby aircraft (cache then live) |
| GET | `/api/radar/nearby-me?lat=&lon=&radius_nm=` | Same + distance/direction |
| GET | `/api/trmnl.json` | TRMNL plugin JSON (`merge_variables`) |
| GET | `/api/radar/my-location` | IP-geolocation (city, lat, lon) |
| GET | `/api/radar/airport/{code}?radius_nm=` | Live aircraft near airport |
| GET | `/api/locations` | Saved locations list |
| POST | `/api/locations` | Add a location |
| DELETE | `/api/locations/{id}` | Remove a location |
| GET | `/api/airports` | Saved airports list |
| POST | `/api/airports` | Add an airport |
| PATCH | `/api/airports/{id}` | Update radius or enabled flag |
| DELETE | `/api/airports/{id}` | Remove an airport |
| GET | `/api/aircraft/search?q=` | Search by callsign or ICAO hex |
| GET | `/api/aircraft/{hex}/history` | Stored observations |
| GET | `/api/favorites` | Favourite aircraft list |
| PUT | `/api/favorites/{hex}` | Add/remove favourite |
| GET | `/api/alerts` | Emergency squawk events |
| GET | `/api/eink/current.png` | Monochrome 1200×1600 PNG |
| GET | `/api/eink/trmnl.png` | TRMNL OG 800×480 B&W PNG |
| GET | `/api/eink/color.png` | Seeed E1004 color 1200×1600 PNG |
| POST | `/api/eink/render` | Force re-render all three images |

Full interactive docs: `http://localhost:8011/docs`

---

## 8. Useful commands

```bash
docker compose ps
docker compose logs -f backend
docker compose logs -f freeflight
docker compose restart backend
docker compose down          # stops stack; does NOT delete database volume
```

**Backup:**
```bash
docker compose exec -T postgres pg_dump -U flight_user flight_radar > backup.sql
```

**Restore:**
```bash
cat backup.sql | docker compose exec -T postgres psql -U flight_user -d flight_radar
```

---

## 9. Configuration reference (`compose.yaml` / `.env`)

| Variable | Default | Description |
|---|---|---|
| `BIND_IP` | `0.0.0.0` | Host IP to bind ports to |
| `FREEFLIGHT_PORT` | `8010` | Host port for FreeFlight |
| `BACKEND_PORT` | `8011` | Host port for dashboard & API |
| `POSTGRES_PASSWORD` | `flight_radar_dev` | PostgreSQL password |
| `LOCAL_POLL_SECONDS` | `30` | Poll interval for locations & airports |
| `WORLD_POLL_SECONDS` | `900` | Worldwide favourites poll interval |
| `RETENTION_DAYS` | `7` | How many days of observations to keep |
| `EINK_WIDTH` | `1200` | Monochrome/color canvas width |
| `EINK_HEIGHT` | `1600` | Monochrome/color canvas height |
| `TRMNL_WIDTH` | `800` | TRMNL canvas width |
| `TRMNL_HEIGHT` | `480` | TRMNL canvas height |

---

## 10. Notes / limitations

1. **Near-Me accuracy:** browser Geolocation is preferred (GPS quality). The IP fallback is city-level only.
2. **Airport coordinate resolution:** depends on FreeFlight's `/v1/airport/{code}` endpoint. If it returns no data, supply lat/lon manually when adding the airport.
3. **World data freshness:** OpenSky world snapshots are cached ~15 min upstream; the 15-min poll default matches that.
4. **Map tiles:** public OpenStreetMap tile service. Follow the tile usage policy; do not bulk-download.
5. **Security:** LAN-only, no authentication. Do not expose through a public reverse proxy without adding auth.
6. **Data rights:** respect ADSB.lol, airplanes.live, ADSB.fi, OpenSky terms. Commercial use may need separate permission.
