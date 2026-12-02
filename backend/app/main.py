"""Home Flight Radar – FastAPI backend v0.5.0

Fast path
─────────
• In-memory radar snapshots (collector writes; /api/radar/local + nearby serve without FreeFlight hop)
• Parallel FreeFlight polls; e-ink render throttled (~2 min)
• /api/trmnl.json – TRMNL private-plugin poll (aviation-monitor merge_variables shape)
• World snapshot cached ~45s
"""

import asyncio
from contextlib import asynccontextmanager
import math
import os
import re
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from threading import Lock
from types import SimpleNamespace
from typing import Optional, List

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, ORJSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

try:
    import orjson

    def _sse_dumps(obj) -> str:
        return orjson.dumps(obj).decode("utf-8")
except ImportError:
    import json

    def _sse_dumps(obj) -> str:
        return json.dumps(obj, separators=(",", ":"))
from pydantic import BaseModel, Field
from PIL import Image, ImageDraw, ImageFont
from sqlalchemy import (
    create_engine, event, insert, String, Float, Boolean, DateTime, Integer, ForeignKey,
    UniqueConstraint, desc, select, text
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

# ──────────────────────────────────────────────────────────────────────────────
# Config
# ──────────────────────────────────────────────────────────────────────────────
DATABASE_URL       = os.getenv("DATABASE_URL", "sqlite:///./flight-radar.db")
FREEFLIGHT_URL     = os.getenv("FREEFLIGHT_URL", "http://localhost:8000").rstrip("/")
LOCAL_POLL_SECONDS = int(os.getenv("LOCAL_POLL_SECONDS", "30"))
WORLD_POLL_SECONDS = int(os.getenv("WORLD_POLL_SECONDS", "30"))
RETENTION_DAYS     = int(os.getenv("RETENTION_DAYS", "7"))
EINK_WIDTH         = int(os.getenv("EINK_WIDTH", "1200"))
EINK_HEIGHT        = int(os.getenv("EINK_HEIGHT", "1600"))
EINK_RADIUS_NM     = float(os.getenv("EINK_RADIUS_NM", "30"))
# TRMNL OG: 800×480 e-paper
TRMNL_WIDTH        = int(os.getenv("TRMNL_WIDTH", "800"))
TRMNL_HEIGHT       = int(os.getenv("TRMNL_HEIGHT", "480"))
# ponytail: FreeFlight/adsb.lol nearby returns [] at 500 NM (250 works). Cap until upstream fixed.
FREEFLIGHT_MAX_RADIUS_NM = float(os.getenv("FREEFLIGHT_MAX_RADIUS_NM", "250"))

_default_img = Path("/app/data/images") if Path("/app").is_dir() else Path("./data/images")
IMAGE_DIR = Path(os.getenv("IMAGE_DIR", str(_default_img)))
IMAGE_DIR.mkdir(parents=True, exist_ok=True)
LATEST_IMAGE       = IMAGE_DIR / "current.png"
TRMNL_IMAGE        = IMAGE_DIR / "trmnl.png"
COLOR_IMAGE        = IMAGE_DIR / "color.png"
PHOTO_DIR = IMAGE_DIR / "photos"
PHOTO_DIR.mkdir(parents=True, exist_ok=True)

# In-memory radar snapshots — collector writes, API reads (ponytail: no Redis)
_CACHE_LOCK = Lock()
_SSE_SUBS: set[asyncio.Queue] = set()
_MAIN_LOOP: Optional[asyncio.AbstractEventLoop] = None
_LIVE_HEX_CACHE: dict[str, tuple[float, dict]] = {}


def _publish_sse(event: str, data: dict):
    """Non-blocking, thread-safe push to all connected /api/stream clients."""
    if not _SSE_SUBS or _MAIN_LOOP is None:
        return
    msg = (event, data)

    def _push():
        for q in list(_SSE_SUBS):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                pass

    try:
        if asyncio.get_running_loop() is _MAIN_LOOP:
            _push()
        else:
            _MAIN_LOOP.call_soon_threadsafe(_push)
    except RuntimeError:
        _MAIN_LOOP.call_soon_threadsafe(_push)
_LOCAL_CACHE: dict[int, dict] = {}          # location_id -> snapshot
_NEARBY_CACHE: dict[str, tuple[float, dict]] = {}  # key -> (monotonic_ts, snapshot)
_WORLD_CACHE: Optional[tuple[float, dict]] = None
_WORLD_TTL = float(os.getenv("WORLD_CACHE_TTL", "45"))
# ponytail: age cutoffs on FreeFlight seen_pos_s; drops ghost tracks (world had ~500/3000 >10s old). Tune if sparse areas look empty.
_LOCAL_MAX_POS_AGE_S = float(os.getenv("LOCAL_MAX_POS_AGE_S", "60"))
_WORLD_MAX_POS_AGE_S = float(os.getenv("WORLD_MAX_POS_AGE_S", "90"))

def _fresh(a: dict, max_age: float) -> bool:
    age = a.get("seen_pos_s")
    if age is None:
        return True
    # Ground / taxiing aircraft ping less frequently than airborne traffic
    limit = max(max_age, 90.0) if a.get("on_ground") else max_age
    return age <= limit
_NEARBY_TTL = float(os.getenv("NEARBY_CACHE_TTL", str(max(LOCAL_POLL_SECONDS, 15) + 5)))
_EINK_EVERY = float(os.getenv("EINK_RENDER_SECONDS", str(max(LOCAL_POLL_SECONDS * 4, 120))))
_last_eink_at = 0.0

# Tiny airline map for TRMNL (full map lives in aviation-monitor Worker — YAGNI here)
_AIRLINE_ICAO = {
    "AAL": "American", "UAL": "United", "DAL": "Delta", "BAW": "British Airways",
    "DLH": "Lufthansa", "AFR": "Air France", "KLM": "KLM", "UAE": "Emirates",
    "QTR": "Qatar", "ETD": "Etihad", "SIA": "Singapore", "CPA": "Cathay",
    "AIC": "Air India", "IG0": "IndiGo", "RYR": "Ryanair", "EZY": "easyJet",
    "FDX": "FedEx", "UPS": "UPS", "SWA": "Southwest", "JBU": "JetBlue",
    "THY": "Turkish", "QFA": "Qantas", "ACA": "Air Canada", "ANA": "All Nippon",
}

# ──────────────────────────────────────────────────────────────────────────────
# Database
# ──────────────────────────────────────────────────────────────────────────────
if DATABASE_URL.startswith("sqlite"):
    engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False, "timeout": 15},
        pool_pre_ping=True,
    )

    @event.listens_for(engine, "connect")
    def _set_sqlite_pragma(dbapi_conn, _):
        cur = dbapi_conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA synchronous=NORMAL")
        cur.execute("PRAGMA busy_timeout=5000")
        cur.close()
else:
    engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=10, max_overflow=20)

Session = sessionmaker(bind=engine, expire_on_commit=False)

class Base(DeclarativeBase):
    pass

class Location(Base):
    __tablename__ = "locations"
    id:         Mapped[int]   = mapped_column(Integer, primary_key=True)
    name:       Mapped[str]   = mapped_column(String(100), nullable=False)
    latitude:   Mapped[float] = mapped_column(Float, nullable=False)
    longitude:  Mapped[float] = mapped_column(Float, nullable=False)
    radius_nm:  Mapped[float] = mapped_column(Float, default=50)
    is_primary: Mapped[bool]  = mapped_column(Boolean, default=False)

class Airport(Base):
    """User-saved airport codes to watch."""
    __tablename__ = "airports"
    id:        Mapped[int]            = mapped_column(Integer, primary_key=True)
    code:      Mapped[str]            = mapped_column(String(10), nullable=False, unique=True)   # ICAO or IATA
    name:      Mapped[Optional[str]]  = mapped_column(String(120))
    latitude:  Mapped[Optional[float]]= mapped_column(Float)   # cached coord
    longitude: Mapped[Optional[float]]= mapped_column(Float)
    radius_nm: Mapped[float]          = mapped_column(Float, default=50)
    enabled:   Mapped[bool]           = mapped_column(Boolean, default=True)

class Aircraft(Base):
    __tablename__ = "aircraft"
    hex:          Mapped[str]            = mapped_column(String(16), primary_key=True)
    callsign:     Mapped[Optional[str]]  = mapped_column(String(32))
    registration: Mapped[Optional[str]]  = mapped_column(String(32))
    aircraft_type:Mapped[Optional[str]]  = mapped_column(String(32))
    military:     Mapped[bool]           = mapped_column(Boolean, default=False)
    favorite:     Mapped[bool]           = mapped_column(Boolean, default=False)
    updated_at:   Mapped[datetime]       = mapped_column(DateTime(timezone=True),
                                              default=lambda: datetime.now(timezone.utc))

class Observation(Base):
    __tablename__ = "observations"
    id:              Mapped[int]            = mapped_column(Integer, primary_key=True)
    hex:             Mapped[str]            = mapped_column(ForeignKey("aircraft.hex"), index=True)
    location_id:     Mapped[Optional[int]]  = mapped_column(ForeignKey("locations.id"), nullable=True, index=True)
    observed_at:     Mapped[datetime]       = mapped_column(DateTime(timezone=True), index=True)
    latitude:        Mapped[float]          = mapped_column(Float)
    longitude:       Mapped[float]          = mapped_column(Float)
    altitude_ft:     Mapped[Optional[float]]= mapped_column(Float)
    ground_speed_kt: Mapped[Optional[float]]= mapped_column(Float)
    track:           Mapped[Optional[float]]= mapped_column(Float)
    squawk:          Mapped[Optional[str]]  = mapped_column(String(8))
    on_ground:       Mapped[bool]           = mapped_column(Boolean, default=False)
    __table_args__ = (UniqueConstraint("hex", "location_id", "observed_at", name="uq_observation_sample"),)

class AlertEvent(Base):
    __tablename__ = "alert_events"
    id:         Mapped[int]           = mapped_column(Integer, primary_key=True)
    hex:        Mapped[str]           = mapped_column(String(16))
    callsign:   Mapped[Optional[str]] = mapped_column(String(32))
    message:    Mapped[str]           = mapped_column(String(250))
    created_at: Mapped[datetime]      = mapped_column(DateTime(timezone=True),
                                          default=lambda: datetime.now(timezone.utc))

# ──────────────────────────────────────────────────────────────────────────────
# Pydantic schemas
# ──────────────────────────────────────────────────────────────────────────────
class LocationIn(BaseModel):
    name:       str   = Field(min_length=1, max_length=100)
    latitude:   float = Field(ge=-90,  le=90)
    longitude:  float = Field(ge=-180, le=180)
    radius_nm:  float = Field(default=50, ge=1, le=500)
    is_primary: bool  = False

class AirportIn(BaseModel):
    code:      str            = Field(min_length=3, max_length=10)
    name:      Optional[str]  = None
    latitude:  Optional[float]= Field(default=None, ge=-90,  le=90)
    longitude: Optional[float]= Field(default=None, ge=-180, le=180)
    radius_nm: float          = Field(default=50, ge=1, le=500)
    enabled:   bool           = True

class AirportUpdate(BaseModel):
    radius_nm: Optional[float] = Field(default=None, ge=1, le=500)
    enabled:   Optional[bool]  = None

class FavoriteIn(BaseModel):
    favorite: bool

# ──────────────────────────────────────────────────────────────────────────────
# Utilities
# ──────────────────────────────────────────────────────────────────────────────
def now_utc():
    return datetime.now(timezone.utc)

def finite_number(value):
    if value is None:
        return None
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError):
        return None

def normalize_aircraft(row: dict) -> dict:
    if not isinstance(row, dict):
        return {"hex": "", "callsign": None, "registration": None, "aircraft_type": None,
                "latitude": None, "longitude": None, "altitude_ft": None,
                "ground_speed_kt": None, "vertical_rate_fpm": None, "track": None, "squawk": None,
                "on_ground": False, "military": False, "distance_nm": None,
                "seen_pos_s": None, "position_source": None}
    lat = finite_number(row.get("lat", row.get("latitude")))
    lon = finite_number(row.get("lon", row.get("longitude")))
    if lat is not None and not -90 <= lat <= 90:
        lat = None
    if lon is not None and not -180 <= lon <= 180:
        lon = None
    return {
        "hex":             str(row.get("hex") or row.get("icao24") or "").strip().lower(),
        "callsign":        (row.get("callsign") or row.get("flight") or "").strip() or None,
        "registration":    row.get("registration") or row.get("r") or None,
        "aircraft_type":   row.get("type") or row.get("t") or None,
        "latitude":        lat,
        "longitude":       lon,
        "altitude_ft":     finite_number(row.get("altitude_ft", row.get("alt_baro"))),
        "ground_speed_kt": finite_number(row.get("ground_speed_kt", row.get("gs"))),
        "vertical_rate_fpm": finite_number(row.get("vertical_rate_fpm", row.get("baro_rate"))),
        "track":           finite_number(row.get("track")),
        "squawk":          str(row.get("squawk")) if row.get("squawk") is not None else None,
        "on_ground":       bool(row.get("on_ground", False)),
        "military":        bool(row.get("military", False)),
        "distance_nm":     row.get("distance_nm"),
        "seen_pos_s":      row.get("seen_pos_s", row.get("seen_pos")),
        "position_source": row.get("position_source"),
    }

_FF_FAILS = 0
_FF_OPEN_UNTIL = 0.0
_FF_CB_THRESHOLD = 2
_FF_CB_COOLDOWN_S = 45.0


async def fetch_json(client: httpx.AsyncClient, path: str, params=None, timeout: float = 2.5):
    global _FF_FAILS, _FF_OPEN_UNTIL
    now_m = time.monotonic()
    if now_m < _FF_OPEN_UNTIL:
        return None
    try:
        r = await client.get(f"{FREEFLIGHT_URL}{path}", params=params, timeout=timeout)
        if r.status_code >= 500 or r.status_code == 429:
            _FF_FAILS += 1
            if _FF_FAILS >= _FF_CB_THRESHOLD:
                _FF_OPEN_UNTIL = now_m + _FF_CB_COOLDOWN_S
                print(f"FreeFlight circuit breaker OPEN for {_FF_CB_COOLDOWN_S}s ({r.status_code} on {path})")
            return None
        r.raise_for_status()
        _FF_FAILS = 0
        return r.json()
    except (httpx.HTTPError, ValueError) as exc:
        _FF_FAILS += 1
        if _FF_FAILS >= _FF_CB_THRESHOLD:
            _FF_OPEN_UNTIL = now_m + _FF_CB_COOLDOWN_S
            print(f"FreeFlight circuit breaker OPEN for {_FF_CB_COOLDOWN_S}s ({exc})")
        return None

def rows_from_payload(payload):
    if not payload:
        return []
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict):
        return []
    for key in ("aircraft", "ac", "states"):
        if isinstance(payload.get(key), list):
            return payload[key]
    return []

_LAST_OBS_LOCK = Lock()
_LAST_OBS_POS: dict[str, tuple[float, float, bool, float]] = {}  # hex -> (lat, lon, on_ground, mono_ts)
_GND_DEDUP_NM = 0.03          # ~55 meters
_GND_HEARTBEAT_S = 600.0      # still write 1 row every 10 min while parked


def save_rows(rows, location_id=None, favorites_only=False):
    if not rows:
        return
    stamp = now_utc()
    now_m = time.monotonic()
    cleaned: dict[str, tuple[dict, float, float]] = {}
    for raw in rows:
        a = normalize_aircraft(raw)
        hx = a["hex"]
        if not hx or a["latitude"] is None or a["longitude"] is None:
            continue
        try:
            lat, lon = float(a["latitude"]), float(a["longitude"])
            if not math.isfinite(lat) or not math.isfinite(lon) or not -90 <= lat <= 90 or not -180 <= lon <= 180:
                continue
        except (TypeError, ValueError):
            continue
        cleaned[hx] = (a, lat, lon)

    if not cleaned:
        return

    with _LAST_OBS_LOCK:
        last_pos_snap = {hx: _LAST_OBS_POS.get(hx) for hx in cleaned}

    with Session() as db:
        existing_map = {
            ac.hex: ac
            for ac in db.scalars(select(Aircraft).where(Aircraft.hex.in_(list(cleaned.keys())))).all()
        }
        obs_batch: list[dict] = []
        pos_updates: dict[str, tuple[float, float, bool, float]] = {}
        alert_objs: list[AlertEvent] = []

        for hx, (a, lat, lon) in cleaned.items():
            existing = existing_map.get(hx)
            if existing is None:
                if favorites_only:
                    continue
                existing = Aircraft(
                    hex=hx,
                    callsign=a["callsign"],
                    registration=a["registration"],
                    aircraft_type=a["aircraft_type"],
                    military=a["military"],
                    updated_at=stamp,
                )
                db.add(existing)
            else:
                if a["callsign"]:
                    existing.callsign = a["callsign"]
                if a["registration"]:
                    existing.registration = a["registration"]
                if a["aircraft_type"]:
                    existing.aircraft_type = a["aircraft_type"]
                existing.military = a["military"]
                existing.updated_at = stamp
                if favorites_only and not existing.favorite:
                    continue

            on_gnd = bool(a["on_ground"])
            is_emergency = a["squawk"] in ("7500", "7600", "7700")
            prev = last_pos_snap.get(hx)

            skip_obs = False
            if on_gnd and not is_emergency and prev is not None:
                p_lat, p_lon, p_gnd, p_ts = prev
                if p_gnd and (now_m - p_ts) < _GND_HEARTBEAT_S:
                    if abs(lat - p_lat) < 0.001 and abs(lon - p_lon) < 0.001:
                        if haversine_nm(p_lat, p_lon, lat, lon) < _GND_DEDUP_NM:
                            skip_obs = True

            if not skip_obs:
                obs_batch.append({
                    "hex": hx,
                    "location_id": location_id,
                    "observed_at": stamp,
                    "latitude": lat,
                    "longitude": lon,
                    "altitude_ft": float(a["altitude_ft"]) if a["altitude_ft"] is not None else None,
                    "ground_speed_kt": float(a["ground_speed_kt"]) if a["ground_speed_kt"] is not None else None,
                    "track": float(a["track"]) if a["track"] is not None else None,
                    "squawk": str(a["squawk"]) if a["squawk"] is not None else None,
                    "on_ground": on_gnd,
                })
                pos_updates[hx] = (lat, lon, on_gnd, now_m)

            if is_emergency:
                message = f"Emergency squawk {a['squawk']}"
                recent = db.scalar(select(AlertEvent.id).where(
                    AlertEvent.hex == hx,
                    AlertEvent.message == message,
                    AlertEvent.created_at >= stamp - timedelta(minutes=10),
                ).limit(1))
                if recent is None:
                    al_row = AlertEvent(hex=hx, callsign=a["callsign"], message=message)
                    db.add(al_row)
                    alert_objs.append(al_row)

        try:
            db.flush()
            if obs_batch:
                db.execute(insert(Observation), obs_batch)
            db.commit()
            if pos_updates:
                with _LAST_OBS_LOCK:
                    _LAST_OBS_POS.update(pos_updates)
                    if len(_LAST_OBS_POS) > 10000:
                        cutoff = now_m - 1800.0
                        stale = [k for k, v in _LAST_OBS_POS.items() if v[3] < cutoff]
                        for k in stale:
                            _LAST_OBS_POS.pop(k, None)
            for al_row in alert_objs:
                _publish_sse("alert", {
                    "id": al_row.id,
                    "hex": al_row.hex,
                    "callsign": al_row.callsign,
                    "message": al_row.message,
                })
        except Exception as exc:
            db.rollback()
            print(f"Observation batch transaction failed: {exc}")

def haversine_nm(lat1, lon1, lat2, lon2):
    r   = 3440.065
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl  = math.radians(lat2-lat1), math.radians(lon2-lon1)
    x   = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 2*r*math.asin(math.sqrt(min(1, x)))

def bearing_deg(lat1, lon1, lat2, lon2):
    return math.degrees(math.atan2(
        math.sin(math.radians(lon2-lon1))*math.cos(math.radians(lat2)),
        math.cos(math.radians(lat1))*math.sin(math.radians(lat2)) -
        math.sin(math.radians(lat1))*math.cos(math.radians(lat2))*math.cos(math.radians(lon2-lon1))
    ))

def compass_dir(lat1, lon1, lat2, lon2):
    b = (bearing_deg(lat1, lon1, lat2, lon2) + 360) % 360
    return ["N", "NE", "E", "SE", "S", "SW", "W", "NW"][round(b / 45) % 8]

_TYPO_PREFIX_FIX = {
    "IG0": "IGO", "AI0": "AIC", "AX0": "AXB", "AK0": "AKJ",
    "SE0": "SEJ", "UK0": "VTI", "BA0": "BAW", "EK0": "UAE",
    "QR0": "QTR", "EY0": "ETD", "SQ0": "SIA",
}

_ICAO_TO_IATA = {
    "IGO": "6E", "AIC": "AI", "AXB": "IX", "AKJ": "QP", "SEJ": "SG", "VTI": "UK",
    "UAE": "EK", "QTR": "QR", "ETD": "EY", "SIA": "SQ", "THY": "TK", "BAW": "BA",
    "DLH": "LH", "AFR": "AF", "KLM": "KL", "CPA": "CX", "ANA": "NH", "QFA": "QF",
    "AAL": "AA", "UAL": "UA", "DAL": "DL", "SWA": "WN", "JBU": "B6", "ACA": "AC",
    "RYR": "FR", "EZY": "U2", "OMA": "WY", "GFA": "GF", "SVA": "SV", "KAC": "KU",
    "ALK": "UL", "MAS": "MH", "THA": "TG", "FDX": "FX", "UPS": "5X",
}

_AIRLINE_ICAO.update({
    "AXB": "Air India Express", "AKJ": "Akasa Air", "SEJ": "SpiceJet",
    "VTI": "Vistara", "OMA": "Oman Air", "GFA": "Gulf Air", "SVA": "Saudia",
    "ALK": "SriLankan", "MAS": "Malaysia Airlines", "THA": "Thai Airways",
})


def _clean_callsign_prefix(cs: str) -> str:
    """Fix pilot FMS typos like IG01142 -> IGO1142."""
    s = cs.strip().upper().replace(" ", "")
    if len(s) >= 4 and s[:3] in _TYPO_PREFIX_FIX and s[3].isdigit():
        return _TYPO_PREFIX_FIX[s[:3]] + s[3:]
    m = re.match(r"^([A-Z]{2})0(\d{2,4}[A-Z]?)$", s)
    if m and (m.group(1) + "O") in _AIRLINE_ICAO:
        return m.group(1) + "O" + m.group(2)
    return s


def airline_from_callsign(call: Optional[str]) -> str:
    if not call:
        return "Other"
    clean = _clean_callsign_prefix(call)
    m = re.match(r"^([A-Z]{3})", clean)
    if m and m.group(1) in _AIRLINE_ICAO:
        return _AIRLINE_ICAO[m.group(1)]
    return m.group(1) if m else "Other"

def _nearby_key(lat: float, lon: float, radius_nm: float) -> str:
    return f"{lat:.3f}:{lon:.3f}:{radius_nm:g}"

def _effective_radius_nm(radius_nm: float) -> float:
    """Clamp to FreeFlight-safe range (large radii come back empty)."""
    return min(max(float(radius_nm), 1.0), FREEFLIGHT_MAX_RADIUS_NM)

def _snapshot_from_rows(rows, lat: float, lon: float, radius_nm: float, name: str = "") -> dict:
    ac = []
    for row in rows:
        a = normalize_aircraft(row)
        if a["latitude"] is None or a["longitude"] is None or not _fresh(a, _LOCAL_MAX_POS_AGE_S):
            continue
        a["distance_nm"] = round(haversine_nm(lat, lon, a["latitude"], a["longitude"]), 1)
        a["direction"] = compass_dir(lat, lon, a["latitude"], a["longitude"])
        a["airline"] = airline_from_callsign(a.get("callsign"))
        ac.append(a)
    ac.sort(key=lambda x: x["distance_nm"] or 999)
    return {
        "count": len(ac),
        "aircraft": ac,
        "center": {"lat": lat, "lon": lon},
        "radius_nm": radius_nm,
        "name": name,
        "updated_at": now_utc().isoformat(),
        "source": "cache",
    }

def _put_nearby_cache(lat, lon, radius_nm, snap: dict):
    key = _nearby_key(lat, lon, radius_nm)
    with _CACHE_LOCK:
        _NEARBY_CACHE[key] = (time.monotonic(), snap)
        if len(_NEARBY_CACHE) > 64:
            oldest = sorted(_NEARBY_CACHE.items(), key=lambda kv: kv[1][0])[:32]
            for k, _ in oldest:
                _NEARBY_CACHE.pop(k, None)
    _publish_sse("nearby", {
        "key": key,
        "lat": lat,
        "lon": lon,
        "radius_nm": radius_nm,
        "snapshot": snap,
    })           

def _get_nearby_cache(lat, lon, radius_nm) -> Optional[dict]:
    key = _nearby_key(lat, lon, radius_nm)
    with _CACHE_LOCK:
        hit = _NEARBY_CACHE.get(key)
    if not hit:
        return None
    ts, snap = hit
    return snap if (time.monotonic() - ts) <= _NEARBY_TTL else None

def _trmnl_merge_variables(snap: dict) -> dict:
    """Shape matching Trmnl-Aviation-monitor Worker.js merge_variables."""
    flights = []
    for a in (snap.get("aircraft") or [])[:5]:
        flights.append({
            "callsign": (a.get("callsign") or a.get("hex") or "").strip(),
            "airline": a.get("airline") or airline_from_callsign(a.get("callsign")),
            "aircraftType": a.get("aircraft_type") or "Unknown",
            "description": a.get("aircraft_type") or "Unknown Aircraft",
            "altitude": int(a["altitude_ft"]) if a.get("altitude_ft") is not None else 0,
            "speed": int(round(a["ground_speed_kt"])) if a.get("ground_speed_kt") is not None else 0,
            "heading": int(a["track"]) if a.get("track") is not None else 0,
            "verticalSpeed": 0,
            "distance": a.get("distance_nm") or 0,
            "direction": a.get("direction") or "—",
            "lat": a.get("latitude"),
            "lon": a.get("longitude"),
            "origin_full": "---",
            "destination_full": "---",
        })
    return {
        "timestamp": now_utc().strftime("%H:%M"),
        "aircraft_count": snap.get("count", len(flights)),
        "flights": flights,
    }

def _load_font(size, bold=False):
    names = ["DejaVuSans-Bold.ttf", "DejaVuSans.ttf"] if bold else ["DejaVuSans.ttf"]
    for name in names:
        try:
            return ImageFont.truetype(name, size)
        except Exception:
            pass
    return ImageFont.load_default()

# ──────────────────────────────────────────────────────────────────────────────
# E-ink renderers
# ──────────────────────────────────────────────────────────────────────────────

def _rows_from_snap(snap: dict):
    """Convert cached aircraft dicts to (dist, ac_ns, obs_ns) for e-ink renderers."""
    result = []
    for a in snap.get("aircraft") or []:
        if a.get("latitude") is None or a.get("longitude") is None:
            continue
        ac = SimpleNamespace(
            hex=a.get("hex"), callsign=a.get("callsign"), registration=a.get("registration"),
            aircraft_type=a.get("aircraft_type"), military=bool(a.get("military")),
        )
        o = SimpleNamespace(
            latitude=a["latitude"], longitude=a["longitude"],
            altitude_ft=a.get("altitude_ft"), ground_speed_kt=a.get("ground_speed_kt"),
            track=a.get("track"), on_ground=bool(a.get("on_ground")),
        )
        result.append((a.get("distance_nm") or 0.0, ac, o))
    return result

def _query_aircraft_for_loc(loc_lat, loc_lon, radius_nm, location_id=None):
    """Prefer in-memory snapshot; fall back to DB latest observations."""
    if location_id is not None:
        with _CACHE_LOCK:
            snap = _LOCAL_CACHE.get(location_id)
        if snap:
            return _rows_from_snap(snap)
    cached = _get_nearby_cache(loc_lat, loc_lon, radius_nm)
    if cached:
        return _rows_from_snap(cached)

    with Session() as db:
        if location_id is not None:
            obs_rows = db.scalars(select(Observation).where(
                Observation.location_id == location_id
            ).order_by(desc(Observation.observed_at)).limit(500)).all()
        else:
            obs_rows = db.scalars(select(Observation).order_by(
                desc(Observation.observed_at)).limit(500)).all()
        latest = {}
        for o in obs_rows:
            latest.setdefault(o.hex, o)
        result = []
        for hx, o in latest.items():
            dist = haversine_nm(loc_lat, loc_lon, o.latitude, o.longitude)
            if dist <= radius_nm:
                a = db.get(Aircraft, hx)
                result.append((dist, a, o))
    result.sort(key=lambda x: x[0])
    return result


def render_eink_mono(loc):
    """Original monochrome 1200×1600 PNG (kept for compatibility)."""
    img = Image.new("RGB", (EINK_WIDTH, EINK_HEIGHT), "white")
    d   = ImageDraw.Draw(img)
    font_big   = _load_font(42, bold=True)
    font       = _load_font(25)
    font_small = _load_font(19)

    aircraft = _query_aircraft_for_loc(loc.latitude, loc.longitude, loc.radius_nm, loc.id)

    d.text((45, 35), "FLIGHT RADAR", fill="black", font=font_big)
    d.text((48, 95), f"{loc.name.upper()}  |  RADIUS {loc.radius_nm:g} NM", fill="black", font=font)
    d.line((40, 140, EINK_WIDTH-40, 140), fill="black", width=3)

    cx, cy, radius = EINK_WIDTH//2, 570, 390
    for frac in (0.25, 0.5, 0.75, 1.0):
        rr = int(radius*frac)
        d.ellipse((cx-rr, cy-rr, cx+rr, cy+rr), outline="black", width=2)
        d.text((cx+rr+8, cy-10), f"{loc.radius_nm*frac:g}", fill="black", font=font_small)
    d.line((cx-radius, cy, cx+radius, cy), fill="#777", width=1)
    d.line((cx, cy-radius, cx, cy+radius), fill="#777", width=1)
    d.ellipse((cx-8, cy-8, cx+8, cy+8), fill="black")

    for dist, a, o in aircraft:
        brg = bearing_deg(loc.latitude, loc.longitude, o.latitude, o.longitude)
        rr  = min(radius, radius*dist/max(loc.radius_nm, 1))
        ang = math.radians(brg)
        x   = cx + rr*math.sin(ang)
        y   = cy - rr*math.cos(ang)
        d.ellipse((x-8, y-8, x+8, y+8), fill="black")

    y = 1010
    d.text((45, y), f"AIRCRAFT IN RANGE: {len(aircraft)}", fill="black", font=font_big)
    y += 65
    d.line((40, y, EINK_WIDTH-40, y), fill="black", width=2)
    y += 20
    d.text((45, y), "CALLSIGN       DIST NM    ALT FT    SPEED KT", fill="black", font=font_small)
    y += 42
    for dist, a, o in aircraft[:9]:
        callsign = (a.callsign or a.registration or a.hex).upper()[:12]
        alt = f"{int(o.altitude_ft):,}" if o.altitude_ft is not None else "—"
        spd = f"{int(o.ground_speed_kt)}" if o.ground_speed_kt is not None else "—"
        d.text((45, y), f"{callsign:<13} {dist:>6.1f}   {alt:>7}   {spd:>6}", fill="black", font=font_small)
        y += 42
    d.text((45, EINK_HEIGHT-55), f"UPDATED {now_utc().strftime('%Y-%m-%d %H:%M UTC')}", fill="black", font=font_small)
    img.save(LATEST_IMAGE, format="PNG")


def render_trmnl(loc):
    """TRMNL OG 800×480 B&W — closest-flight hero layout (aviation-monitor inspired)."""
    W, H = TRMNL_WIDTH, TRMNL_HEIGHT
    img = Image.new("1", (W, H), 1)  # 1=white, 0=black
    d = ImageDraw.Draw(img)

    font_hdr = _load_font(16, bold=True)
    font_cs = _load_font(64, bold=True)
    font_air = _load_font(18, bold=True)
    font_metric = _load_font(36, bold=True)
    font_label = _load_font(12, bold=True)
    font_small = _load_font(14)
    font_tiny = _load_font(11)

    aircraft = _query_aircraft_for_loc(loc.latitude, loc.longitude, loc.radius_nm, loc.id)
    ts = now_utc().strftime("%H:%M")

    # Header
    d.rectangle((0, 0, W, 36), fill=0)
    d.text((12, 8), "PROXIMATE TRAFFIC", fill=1, font=font_hdr)
    d.text((W - 150, 8), f"{ts}  |  {len(aircraft)} A/C", fill=1, font=font_hdr)

    if not aircraft:
        d.text((W // 2 - 90, H // 2 - 10), "SCANNING SKY...", fill=0, font=font_air)
        img.save(TRMNL_IMAGE, format="PNG")
        return

    dist, a, o = aircraft[0]
    cs = (a.callsign or a.registration or a.hex or "?").strip().upper()[:8]
    airline = airline_from_callsign(a.callsign)
    typ = (a.aircraft_type or "—").upper()[:10]
    direction = compass_dir(loc.latitude, loc.longitude, o.latitude, o.longitude)
    alt = int(o.altitude_ft) if o.altitude_ft is not None else 0
    spd = int(o.ground_speed_kt) if o.ground_speed_kt is not None else 0
    hdg = int(o.track) if o.track is not None else 0

    # Hero callsign + distance/direction
    d.text((16, 48), cs, fill=0, font=font_cs)
    d.text((W - 170, 55), f"{dist:.1f} NM", fill=0, font=font_air)
    d.rectangle((W - 70, 85, W - 16, 112), fill=0)
    d.text((W - 58, 90), direction, fill=1, font=font_air)

    d.text((16, 120), f"{airline}  ·  {typ}", fill=0, font=font_air)
    d.text((16, 148), f"{loc.name[:22]}  ·  {loc.radius_nm:g} NM radius", fill=0, font=font_tiny)

    # Next closest (compact)
    y = 172
    d.line((16, y, W - 16, y), fill=0, width=1)
    y += 8
    for dist_i, ai, oi in aircraft[1:5]:
        csi = (ai.callsign or ai.registration or ai.hex or "?").upper()[:8]
        alti = f"{int(oi.altitude_ft):,}" if oi.altitude_ft is not None else "—"
        spdi = f"{int(oi.ground_speed_kt)}" if oi.ground_speed_kt is not None else "—"
        diri = compass_dir(loc.latitude, loc.longitude, oi.latitude, oi.longitude)
        d.text((16, y), f"{csi:<8}  {dist_i:>5.1f}nm  {diri:<2}  {alti:>7}ft  {spdi:>4}kt", fill=0, font=font_small)
        y += 22

    # Footer metrics bar (alt / spd / hdg) — aviation-monitor style
    foot_h = 100
    d.rectangle((0, H - foot_h, W, H), fill=0)
    d.rectangle((2, H - foot_h + 2, W - 2, H - 2), fill=1)
    col_w = W // 3
    for i, (label, val, unit) in enumerate((
        ("ALTITUDE", str(alt), "ft"),
        ("SPEED", str(spd), "kts"),
        ("HEADING", str(hdg), "°"),
    )):
        cx = i * col_w + col_w // 2
        d.text((cx - 36, H - foot_h + 10), label, fill=0, font=font_label)
        d.text((cx - 50, H - foot_h + 32), val, fill=0, font=font_metric)
        d.text((cx + 40, H - foot_h + 48), unit, fill=0, font=font_tiny)
        if i < 2:
            d.line((col_w * (i + 1), H - foot_h + 8, col_w * (i + 1), H - 8), fill=0, width=1)

    img.save(TRMNL_IMAGE, format="PNG")


def render_color_eink(loc):
    """Seeed E1004 / color e-paper – 1200×1600, 5-color Waveshare-style palette."""
    # Safe 5-color e-paper palette: black, white, red, yellow, green
    BLACK   = (0,   0,   0)
    WHITE   = (255, 255, 255)
    RED     = (200,  40,  40)
    YELLOW  = (230, 200,  20)
    GREEN   = ( 30, 160,  80)
    DARKGRAY= ( 70,  70,  70)
    MIDGRAY = (140, 140, 140)

    W, H = EINK_WIDTH, EINK_HEIGHT
    img  = Image.new("RGB", (W, H), WHITE)
    d    = ImageDraw.Draw(img)

    font_title  = _load_font(50, bold=True)
    font_big    = _load_font(36, bold=True)
    font        = _load_font(26)
    font_small  = _load_font(20)
    font_tiny   = _load_font(16)

    aircraft = _query_aircraft_for_loc(loc.latitude, loc.longitude, loc.radius_nm, loc.id)

    # Header bar
    d.rectangle((0, 0, W, 90), fill=BLACK)
    d.text((22, 15), "✈  FLIGHT RADAR", fill=WHITE, font=font_title)
    d.text((22, 100), f"{loc.name.upper()}   RADIUS {loc.radius_nm:g} NM", fill=BLACK, font=font)
    d.line((0, 148, W, 148), fill=BLACK, width=4)

    # ── Radar scope ──────────────────────────────────────────────────────────
    cx, cy = W//2, 580
    scope_r = 400

    # Concentric rings with NM labels
    for frac, label_col in ((0.25, MIDGRAY), (0.5, DARKGRAY), (0.75, DARKGRAY), (1.0, BLACK)):
        rr = int(scope_r * frac)
        d.ellipse((cx-rr, cy-rr, cx+rr, cy+rr), outline=label_col, width=2)
        d.text((cx+rr+6, cy-12), f"{loc.radius_nm*frac:.0f}", fill=DARKGRAY, font=font_tiny)

    d.line((cx-scope_r, cy, cx+scope_r, cy), fill=MIDGRAY, width=1)
    d.line((cx, cy-scope_r, cx, cy+scope_r), fill=MIDGRAY, width=1)
    # Home dot
    d.ellipse((cx-10, cy-10, cx+10, cy+10), fill=RED)

    # Aircraft dots
    for idx, (dist, a, o) in enumerate(aircraft):
        brg = bearing_deg(loc.latitude, loc.longitude, o.latitude, o.longitude)
        rr  = min(scope_r, scope_r * dist / max(loc.radius_nm, 1))
        ang = math.radians(brg)
        px  = cx + rr * math.sin(ang)
        py  = cy - rr * math.cos(ang)
        dot_col = RED if a and a.military else GREEN
        if o.on_ground:
            dot_col = YELLOW
        r = 9
        d.ellipse((px-r, py-r, px+r, py+r), fill=dot_col)
        if dist < loc.radius_nm * 0.4 and a:
            label = (a.callsign or a.registration or a.hex).upper()[:8]
            d.text((px+12, py-8), label, fill=BLACK, font=font_tiny)

    # ── Aircraft count banner ─────────────────────────────────────────────────
    banner_y = cy + scope_r + 30
    d.rectangle((0, banner_y, W, banner_y+70), fill=BLACK)
    d.text((22, banner_y+12), f"AIRCRAFT IN RANGE: {len(aircraft)}", fill=WHITE, font=font_big)

    # ── Legend ───────────────────────────────────────────────────────────────
    leg_y = banner_y + 85
    d.ellipse((22, leg_y+4, 36, leg_y+18), fill=GREEN)
    d.text((44, leg_y), "Airborne", fill=BLACK, font=font_small)
    d.ellipse((180, leg_y+4, 194, leg_y+18), fill=YELLOW)
    d.text((202, leg_y), "On ground", fill=BLACK, font=font_small)
    d.ellipse((370, leg_y+4, 384, leg_y+18), fill=RED)
    d.text((392, leg_y), "Military", fill=BLACK, font=font_small)

    # ── Table ────────────────────────────────────────────────────────────────
    tbl_y = leg_y + 48
    d.line((22, tbl_y, W-22, tbl_y), fill=BLACK, width=2)
    tbl_y += 8
    hdr = f"{'CALLSIGN':<13} {'REG':<10} {'TYPE':<8} {'DIST NM':>8} {'ALT FT':>8} {'SPD KT':>7} {'HDG':>5}"
    d.text((22, tbl_y), hdr, fill=DARKGRAY, font=font_tiny)
    tbl_y += 28

    for dist, a, o in aircraft[:12]:
        if tbl_y + 30 > H - 50:
            break
        cs  = (a.callsign or a.registration or a.hex).upper()[:12] if a else a
        reg = (a.registration or "—")[:9] if a else "—"
        typ = (a.aircraft_type or "—")[:7] if a else "—"
        alt = f"{int(o.altitude_ft):,}" if o.altitude_ft is not None else "—"
        spd = f"{int(o.ground_speed_kt)}" if o.ground_speed_kt is not None else "—"
        hdg = f"{int(o.track)}°" if o.track is not None else "—"
        row_col = RED if a and a.military else BLACK
        line    = f"{cs:<13} {reg:<10} {typ:<8} {dist:>8.1f} {alt:>8} {spd:>7} {hdg:>5}"
        d.text((22, tbl_y), line, fill=row_col, font=font_tiny)
        tbl_y += 28

    # Footer
    d.line((0, H-50, W, H-50), fill=BLACK, width=2)
    d.text((22, H-40), f"UPDATED  {now_utc().strftime('%Y-%m-%d  %H:%M UTC')}", fill=DARKGRAY, font=font_small)

    img.save(COLOR_IMAGE, format="PNG")


def render_eink(loc):
    """Render all three e-ink images."""
    render_eink_mono(loc)
    render_trmnl(loc)
    render_color_eink(loc)


# ──────────────────────────────────────────────────────────────────────────────
# Prune
# ──────────────────────────────────────────────────────────────────────────────


def _prune_photo_cache():
    """Remove cached aircraft photos older than PHOTO_CACHE_DAYS or exceeding PHOTO_CACHE_MAX_FILES."""
    max_days = int(os.getenv("PHOTO_CACHE_DAYS", "30"))
    max_files = int(os.getenv("PHOTO_CACHE_MAX_FILES", "5000"))

    photo_dir = globals().get("PHOTO_DIR")
    if photo_dir is None:
        base_img = globals().get("IMAGES_DIR")
        if base_img is not None:
            photo_dir = Path(base_img) / "photos"
        else:
            photo_dir = Path(os.getenv("DATA_DIR", "/app/data")) / "images" / "photos"
    else:
        photo_dir = Path(photo_dir)

    if not photo_dir.exists() or not photo_dir.is_dir():
        return

    cutoff = time.time() - (max_days * 86400)
    kept: list[tuple[float, Path]] = []
    removed = 0

    try:
        for entry in photo_dir.iterdir():
            if not entry.is_file():
                continue
            try:
                mtime = entry.stat().st_mtime
                if mtime < cutoff:
                    entry.unlink(missing_ok=True)
                    removed += 1
                else:
                    kept.append((mtime, entry))
            except OSError:
                continue

        if len(kept) > max_files:
            kept.sort(key=lambda item: item[0])
            excess = len(kept) - max_files
            for _, old_path in kept[:excess]:
                try:
                    old_path.unlink(missing_ok=True)
                    removed += 1
                except OSError:
                    continue
    except OSError as exc:
        print(f"Photo cache prune error: {exc}")
        return

    if removed:
        print(f"Pruned {removed} expired cached aircraft photo(s) from {photo_dir}")


def prune_retained_data():
    cutoff = now_utc() - timedelta(days=max(1, RETENTION_DAYS))
    with Session() as db:
        db.query(Observation).filter(Observation.observed_at < cutoff).delete(synchronize_session=False)
        db.query(AlertEvent).filter(AlertEvent.created_at < cutoff).delete(synchronize_session=False)
        db.flush()
        stale = select(Aircraft.hex).where(
            Aircraft.favorite.is_(False),
            ~select(Observation.id).where(Observation.hex == Aircraft.hex).exists(),
        )
        db.query(Aircraft).filter(Aircraft.hex.in_(stale)).delete(synchronize_session=False)
        db.commit()
    _prune_photo_cache()


# ──────────────────────────────────────────────────────────────────────────────
# Background collector
# ──────────────────────────────────────────────────────────────────────────────
def _load_collector_targets():
    with Session() as db:
        locations = db.scalars(select(Location).order_by(desc(Location.is_primary), Location.id)).all()
        airports = db.scalars(select(Airport).where(Airport.enabled.is_(True))).all()
        favorites = set(db.scalars(select(Aircraft.hex).where(Aircraft.favorite.is_(True))).all())
    return locations, airports, favorites


async def collector():
    global _last_eink_at, _WORLD_CACHE
    await asyncio.sleep(2)
    async with httpx.AsyncClient(timeout=httpx.Timeout(20, connect=5)) as client:
        last_world = 0.0
        last_prune = 0.0
        while True:
            try:
                locations, airports, favorites = await asyncio.to_thread(_load_collector_targets)

                # Staggered background fetches so every saved location & airport stays warm without 429s
                for loc in locations:
                    r_eff = _effective_radius_nm(loc.radius_nm)
                    rows = await _fetch_nearby_merged(loc.latitude, loc.longitude, r_eff, background=True)
                    if not rows:
                        continue
                    snap = _snapshot_from_rows(rows, loc.latitude, loc.longitude, r_eff, loc.name)
                    with _CACHE_LOCK:
                        _LOCAL_CACHE[loc.id] = snap
                    _publish_sse("local", {"location_id": loc.id, "snapshot": snap})
                    if snap["count"] > 0:
                        _put_nearby_cache(loc.latitude, loc.longitude, r_eff, snap)
                    await asyncio.to_thread(save_rows, rows, loc.id)

                ap_ready = [ap for ap in airports if ap.latitude is not None and ap.longitude is not None]
                for ap in ap_ready:
                    r_eff = _effective_radius_nm(ap.radius_nm)
                    rows = await _fetch_nearby_merged(ap.latitude, ap.longitude, r_eff, background=True)
                    if not rows:
                        continue
                    snap = _snapshot_from_rows(rows, ap.latitude, ap.longitude, r_eff, ap.code or "")
                    if snap["count"] > 0:
                        _put_nearby_cache(ap.latitude, ap.longitude, r_eff, snap)
                    await asyncio.to_thread(save_rows, rows, None)

                loop_time = time.monotonic()
                if loop_time - last_world >= WORLD_POLL_SECONDS:
                    payload = await fetch_json(client, "/v1/flights/world", timeout=8.0)
                    world_rows = rows_from_payload(payload)
                    if world_rows:
                        normalized = [a for a in (normalize_aircraft(x) for x in world_rows) if _fresh(a, _WORLD_MAX_POS_AGE_S)]
                        with _CACHE_LOCK:
                            _WORLD_CACHE = (loop_time, {
                                "count": len(normalized),
                                "aircraft": normalized,
                                "source": "FreeFlight world snapshot",
                                "updated_at": now_utc().isoformat(),
                            })
                        _publish_sse("world", {"count": len(normalized)})
                    if favorites and world_rows:
                        filtered = [
                            r for r in world_rows
                            if str(r.get("hex") or r.get("icao24") or "").lower() in favorites
                        ]
                        await asyncio.to_thread(save_rows, filtered, None, True)
                    last_world = loop_time

                # Throttle e-ink PNG render (devices poll slowly; PNGs are expensive)
                if locations and (loop_time - _last_eink_at) >= _EINK_EVERY:
                    primary = next((l for l in locations if l.is_primary), locations[0])
                    await asyncio.to_thread(render_eink, primary)
                    _last_eink_at = loop_time

                if loop_time - last_prune >= 3600:
                    await asyncio.to_thread(prune_retained_data)
                    last_prune = loop_time

            except Exception as exc:
                print(f"Collector loop error: {exc}")
            await asyncio.sleep(max(LOCAL_POLL_SECONDS, 15))


# ──────────────────────────────────────────────────────────────────────────────
# App setup
# ──────────────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    global _MAIN_LOOP
    _MAIN_LOOP = asyncio.get_running_loop()
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_obs_hex_time ON observations (hex, observed_at)"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_aircraft_callsign ON aircraft (callsign)"))
    # Planespotters rejects generic/default httpx UA — identify the app.
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(25, connect=5),
        headers={"User-Agent": "HomeFlightRadar/0.5 (+https://github.com/arjunsuja/flight-tracker)"},
    )
    task = asyncio.create_task(collector(), name="flight-data-collector")
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.state.http.aclose()

_STATIC_DIR = Path(os.getenv("STATIC_DIR", "/app/static" if Path("/app/static").is_dir() else str(Path(__file__).resolve().parent.parent / "static")))

app = FastAPI(
    title="Home Flight Radar",
    version="0.5.0",
    lifespan=lifespan,
    default_response_class=ORJSONResponse,
)
app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=5)
app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")


# ──────────────────────────────────────────────────────────────────────────────
# Core routes
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
def index():
    return FileResponse(
        str(_STATIC_DIR / "index.html"),
        headers={"Cache-Control": "no-store"},
    )

@app.get("/health")
def health():
    try:
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
        return {"ok": True, "database": "ok", "time": now_utc().isoformat()}
    except Exception as exc:
        raise HTTPException(503, detail="Database unavailable") from exc

@app.get("/api/providers")
async def providers():
    payload = await fetch_json(app.state.http, "/v1/providers")
    if payload is None:
        raise HTTPException(503, "FreeFlight unavailable")
    return payload


# ──────────────────────────────────────────────────────────────────────────────
# Radar endpoints
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/api/radar/world")
async def world(limit: int = Query(3000, ge=1, le=20000)):
    global _WORLD_CACHE
    now_m = time.monotonic()
    with _CACHE_LOCK:
        hit = _WORLD_CACHE
    if hit and (now_m - hit[0]) <= _WORLD_TTL:
        cached = hit[1]
        ac = cached["aircraft"][:limit]
        return {**cached, "aircraft": ac, "returned": len(ac), "source": "memory cache"}

    payload = await fetch_json(app.state.http, "/v1/flights/world")
    if payload is None:
        if hit:
            ac = hit[1]["aircraft"][:limit]
            return {**hit[1], "aircraft": ac, "returned": len(ac), "source": "stale cache"}
        raise HTTPException(503, "FreeFlight world data unavailable")
    rows = rows_from_payload(payload)
    normalized = [a for a in (normalize_aircraft(x) for x in rows) if _fresh(a, _WORLD_MAX_POS_AGE_S)]
    snap = {
        "count": len(normalized),
        "aircraft": normalized,
        "source": "FreeFlight world snapshot",
        "updated_at": now_utc().isoformat(),
    }
    with _CACHE_LOCK:
        _WORLD_CACHE = (now_m, snap)
    ac = normalized[:limit]
    return {**snap, "aircraft": ac, "returned": len(ac)}

_BOUNDS_CACHE: dict[str, tuple[float, dict]] = {}
_BOUNDS_TTL = 5.0


async def _fetch_fr24_box(north: float, south: float, west: float, east: float, limit: int = 1500) -> list[dict]:
    """Fetch live FR24 aircraft for an arbitrary lat/lon bounding box."""
    n = max(-90.0, min(90.0, north))
    s = max(-90.0, min(90.0, south))
    w = max(-180.0, min(180.0, west))
    e = max(-180.0, min(180.0, east))
    if n <= s or e <= w:
        return []
    bounds = f"{n:.3f},{s:.3f},{w:.3f},{e:.3f}"
    try:
        url = (
            f"https://data-cloud.flightradar24.com/zones/fcgi/feed.js"
            f"?bounds={bounds}&faa=1&satellite=1&mlat=1&flarm=1&adsb=1"
            f"&gnd=1&air=1&vehicles=0&estimated=1&maxage=14400&gliders=1&stats=0"
        )
        resp = await app.state.http.get(url, headers=_FR24_HEADERS, timeout=4.5)
        if resp.status_code != 200:
            print(f"FR24 box HTTP {resp.status_code}")
            return []
        data = resp.json() or {}
    except (httpx.HTTPError, ValueError) as exc:
        print(f"FR24 box failed: {exc}")
        return []

    out: list[dict] = []
    for k, v in data.items():
        if not isinstance(v, list) or len(v) < 6:
            continue
        lat_f = finite_number(v[1])
        lon_f = finite_number(v[2])
        if lat_f is None or lon_f is None:
            continue
        hx = str(v[0] or "").strip().lower()
        if not hx or hx == "000000":
            hx = f"fr24-{str(k).strip().lower()}"[:16]
        trk_f = finite_number(v[3])
        alt_f = finite_number(v[4])
        spd_f = finite_number(v[5])
        sqk = str(v[6]).strip() if len(v) > 6 and v[6] else None
        atype = str(v[8]).strip().upper() if len(v) > 8 and v[8] else None
        reg = str(v[9]).strip().upper() if len(v) > 9 and v[9] else None
        flt = v[13] if len(v) > 13 else None
        gnd_flag = bool(v[14]) if len(v) > 14 else False
        vrate_f = finite_number(v[15]) if len(v) > 15 else None
        cs_raw = (v[16] if len(v) > 16 and v[16] else flt) or ""
        cs = str(cs_raw).strip().upper() or None
        on_gnd = gnd_flag or (alt_f is not None and alt_f <= 50 and (spd_f or 0) < 40)
        raw = {
            "hex": hx,
            "lat": lat_f,
            "lon": lon_f,
            "alt_baro": "ground" if on_gnd else alt_f,
            "gs": spd_f,
            "track": trk_f,
            "baro_rate": vrate_f,
            "squawk": sqk,
            "flight": cs,
            "r": reg,
            "t": atype,
            "on_ground": on_gnd,
            "seen_pos_s": 5.0,
        }
        norm = normalize_aircraft(raw)
        norm["airline"] = airline_from_callsign(norm.get("callsign"))
        out.append(norm)
        if len(out) >= limit:
            break
    return out


@app.get("/api/radar/bounds")
async def radar_bounds(
    north: float = Query(ge=-90, le=90),
    south: float = Query(ge=-90, le=90),
    west:  float = Query(ge=-180, le=180),
    east:  float = Query(ge=-180, le=180),
    limit: int   = Query(1500, ge=1, le=5000),
):
    """Live FR24 + in-memory ADS-B merge for the visible Global map viewport (zoom >= 6)."""
    key = f"{round(north,1)}:{round(south,1)}:{round(west,1)}:{round(east,1)}"
    now_m = time.monotonic()
    hit = _BOUNDS_CACHE.get(key)
    if hit and (now_m - hit[0]) <= _BOUNDS_TTL:
        return hit[1]

    fr24 = await _fetch_fr24_box(north, south, west, east, limit=limit)
    by_hex: dict[str, dict] = {a["hex"]: a for a in fr24 if a.get("hex")}

    with _CACHE_LOCK:
        pools = []
        if _WORLD_CACHE:
            pools.append(_WORLD_CACHE[1].get("aircraft") or [])
        for _, snap in _NEARBY_CACHE.values():
            pools.append(snap.get("aircraft") or [])

    for pool in pools:
        for a in pool:
            hx = a.get("hex")
            la, lo = a.get("latitude"), a.get("longitude")
            if not hx or la is None or lo is None:
                continue
            if south <= la <= north and west <= lo <= east:
                if hx not in by_hex:
                    by_hex[hx] = a
                elif a.get("military"):
                    merged = dict(by_hex[hx])
                    merged["military"] = True
                    by_hex[hx] = merged

    ac_list = list(by_hex.values())[:limit]
    snap = {
        "count": len(ac_list),
        "aircraft": ac_list,
        "source": "fr24_viewport",
        "updated_at": now_utc().isoformat(),
    }
    _BOUNDS_CACHE[key] = (now_m, snap)
    if len(_BOUNDS_CACHE) > 32:
        oldest = sorted(_BOUNDS_CACHE.items(), key=lambda kv: kv[1][0])[:16]
        for k, _ in oldest:
            _BOUNDS_CACHE.pop(k, None)
    return snap


@app.get("/api/radar/local")
def radar_local(location_id: Optional[int] = None):
    """Instant local radar from collector snapshot (no FreeFlight round-trip)."""
    with _CACHE_LOCK:
        if location_id is not None and location_id in _LOCAL_CACHE:
            return _LOCAL_CACHE[location_id]
        snaps = list(_LOCAL_CACHE.values())
    if location_id is None and snaps:
        # Prefer primary location snap if present
        with Session() as db:
            primary = db.scalars(select(Location).order_by(desc(Location.is_primary), Location.id)).first()
        if primary and primary.id in _LOCAL_CACHE:
            with _CACHE_LOCK:
                return _LOCAL_CACHE[primary.id]
        with _CACHE_LOCK:
            # first cached location
            if _LOCAL_CACHE:
                return next(iter(_LOCAL_CACHE.values()))
    raise HTTPException(503, "Local radar cache empty — wait for first collector poll")

@app.get("/api/radar/nearby")
async def nearby(
    lat:       float = Query(ge=-90, le=90),
    lon:       float = Query(ge=-180, le=180),
    radius_nm: float = Query(50, ge=1, le=500),
):
    r = _effective_radius_nm(radius_nm)
    cached, is_stale = _get_nearby_cache_flex(lat, lon, r, max_stale_s=120.0)
    if cached:
        if is_stale:
            asyncio.create_task(_warm_nearby_cache(lat, lon, r, ""))
        return cached
    rows = await _fetch_nearby_merged(lat, lon, r)
    snap = _snapshot_from_rows(rows, lat, lon, r)
    snap["source"] = "live"
    snap["radius_nm"] = r
    snap["requested_radius_nm"] = radius_nm
    if snap["count"] > 0:
        _put_nearby_cache(lat, lon, r, snap)
    return snap

@app.get("/api/radar/my-location")
async def my_location():
    """
    Return an approximate location via ip-api.com (no key needed, LAN-side only).
    The browser UI can call this then immediately call /api/radar/nearby-me.
    """
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get("http://ip-api.com/json/?fields=lat,lon,city,regionName,country,query")
            r.raise_for_status()
            data = r.json()
        return {
            "latitude":  data.get("lat"),
            "longitude": data.get("lon"),
            "city":      data.get("city"),
            "region":    data.get("regionName"),
            "country":   data.get("country"),
            "ip":        data.get("query"),
        }
    except Exception as exc:
        raise HTTPException(503, f"Location lookup failed: {exc}")

@app.get("/api/radar/nearby-me")
async def nearby_me(
    lat:       float = Query(ge=-90,  le=90),
    lon:       float = Query(ge=-180, le=180),
    radius_nm: float = Query(50, ge=1, le=500),
):
    """Aircraft within radius_nm — stale-while-revalidate cache + merged feeds."""
    return await nearby(lat=lat, lon=lon, radius_nm=radius_nm)


# ──────────────────────────────────────────────────────────────────────────────
# Airport endpoints
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/api/airports")
def get_airports():
    with Session() as db:
        return [{"id": a.id, "code": a.code, "name": a.name,
                 "latitude": a.latitude, "longitude": a.longitude,
                 "radius_nm": a.radius_nm, "enabled": a.enabled}
                for a in db.scalars(select(Airport).order_by(Airport.code)).all()]

_AIRPORTS_ICAO = None
_AIRPORTS_IATA = None

def _lookup_airport_local(code: str):
    """Look up airport (lat, lon, name) from airportsdata (ICAO or IATA)."""
    global _AIRPORTS_ICAO, _AIRPORTS_IATA
    try:
        import airportsdata
        if _AIRPORTS_ICAO is None:
            _AIRPORTS_ICAO = airportsdata.load("ICAO")
        if _AIRPORTS_IATA is None:
            _AIRPORTS_IATA = airportsdata.load("IATA")
    except Exception as exc:  # stale image without airportsdata shows here, not as a silent miss
        print(f"airportsdata load failed: {exc}")
        return None, None, None
    rec = _AIRPORTS_ICAO.get(code) or _AIRPORTS_IATA.get(code)
    if rec:
        return rec.get("lat"), rec.get("lon"), rec.get("name")
    return None, None, None

def resolve_airport_coords(code: str):
    """Resolve (lat, lon, name) from airportsdata. FreeFlight has no airport endpoint (404), so no fallback."""
    return _lookup_airport_local(code)

@app.post("/api/airports")
async def add_airport(body: AirportIn):
    code = body.code.strip().upper()
    lat, lon, resolved_name = body.latitude, body.longitude, None
    if lat is None or lon is None:
        lat, lon, resolved_name = resolve_airport_coords(code)
        if lat is None or lon is None:
            raise HTTPException(422, f"Unknown airport code {code}: pick it from search")
    with Session() as db:
        existing = db.scalar(select(Airport).where(Airport.code == code))
        if existing:
            raise HTTPException(409, f"Airport {code} already saved")
        ap = Airport(code=code, name=body.name or resolved_name, latitude=lat, longitude=lon,
                     radius_nm=body.radius_nm, enabled=body.enabled)
        db.add(ap)
        db.commit()
        db.refresh(ap)
        asyncio.create_task(_warm_nearby_cache(ap.latitude, ap.longitude, _effective_radius_nm(ap.radius_nm), ap.code))
        return {"id": ap.id, "code": ap.code, "name": ap.name,
                "latitude": ap.latitude, "longitude": ap.longitude,
                "radius_nm": ap.radius_nm, "enabled": ap.enabled}

@app.patch("/api/airports/{airport_id}")
def update_airport(airport_id: int, body: AirportUpdate):
    with Session() as db:
        ap = db.get(Airport, airport_id)
        if not ap:
            raise HTTPException(404, "Airport not found")
        if body.radius_nm is not None:
            ap.radius_nm = body.radius_nm
        if body.enabled is not None:
            ap.enabled = body.enabled
        db.commit()
        return {"id": ap.id, "code": ap.code, "radius_nm": ap.radius_nm, "enabled": ap.enabled}

@app.delete("/api/airports/{airport_id}")
def delete_airport(airport_id: int):
    with Session() as db:
        ap = db.get(Airport, airport_id)
        if not ap:
            raise HTTPException(404, "Airport not found")
        db.delete(ap)
        db.commit()
    return {"deleted": True}

async def _warm_nearby_cache(lat: float, lon: float, r: float, name: str):
    payload = await fetch_json(app.state.http, "/v1/flights/nearby", {"lat": lat, "lon": lon, "radius_nm": r})
    if payload:
        snap = _snapshot_from_rows(rows_from_payload(payload), lat, lon, r, name)
        if snap["count"] > 0:
            _put_nearby_cache(lat, lon, r, snap)


def _get_nearby_cache_flex(lat: float, lon: float, r: float) -> Optional[dict]:
    """Return exact cache hit, OR filter an existing larger-radius cache hit for the same coordinates."""
    exact = _get_nearby_cache(lat, lon, r)
    if exact:
        return exact
    prefix = f"{lat:.3f}:{lon:.3f}:"
    now_m = time.monotonic()
    with _CACHE_LOCK:
        candidates = [
            snap for k, (ts, snap) in _NEARBY_CACHE.items()
            if k.startswith(prefix) and (now_m - ts) <= _NEARBY_TTL and (snap.get("radius_nm") or 0) >= r
        ]
    if not candidates:
        return None
    base = candidates[0]
    ac = [a for a in (base.get("aircraft") or []) if (a.get("distance_nm") or 999) <= r]
    return {**base, "count": len(ac), "aircraft": ac, "radius_nm": r, "source": "cache"}

_FF_SEM = asyncio.Semaphore(2)
_AL_LOCK = asyncio.Lock()
_AL_LAST_TS = 0.0
_FR24_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Accept": "application/json",
}


async def _fetch_fr24_bounds(lat: float, lon: float, r_nm: float) -> list[dict]:
    """Fetch live aircraft from Flightradar24 zone feed (keeps satellite/MLAT/estimated flights with empty ICAO hex)."""
    dlat = r_nm / 60.0
    dlon = r_nm / (60.0 * max(math.cos(math.radians(lat)), 0.15))
    north = min(90.0, lat + dlat)
    south = max(-90.0, lat - dlat)
    west = max(-180.0, lon - dlon)
    east = min(180.0, lon + dlon)
    bounds = f"{north:.3f},{south:.3f},{west:.3f},{east:.3f}"
    try:
        url = (
            f"https://data-cloud.flightradar24.com/zones/fcgi/feed.js"
            f"?bounds={bounds}&faa=1&satellite=1&mlat=1&flarm=1&adsb=1"
            f"&gnd=1&air=1&vehicles=0&estimated=1&maxage=14400&gliders=1&stats=0"
        )
        resp = await app.state.http.get(url, headers=_FR24_HEADERS, timeout=4.5)
        if resp.status_code != 200:
            print(f"FR24 bounds HTTP {resp.status_code}")
            return []
        data = resp.json() or {}
    except (httpx.HTTPError, ValueError) as exc:
        print(f"FR24 bounds failed: {exc}")
        return []

    out: list[dict] = []
    for k, v in data.items():
        if not isinstance(v, list) or len(v) < 6:
            continue
        lat_f = finite_number(v[1])
        lon_f = finite_number(v[2])
        if lat_f is None or lon_f is None:
            continue
        if haversine_nm(lat, lon, lat_f, lon_f) > r_nm:
            continue
        hx = str(v[0] or "").strip().lower()
        if not hx or hx == "000000":
            hx = f"fr24-{str(k).strip().lower()}"[:16]
        trk_f = finite_number(v[3])
        alt_f = finite_number(v[4])
        spd_f = finite_number(v[5])
        sqk = str(v[6]).strip() if len(v) > 6 and v[6] else None
        atype = str(v[8]).strip().upper() if len(v) > 8 and v[8] else None
        reg = str(v[9]).strip().upper() if len(v) > 9 and v[9] else None
        flt = v[13] if len(v) > 13 else None
        gnd_flag = bool(v[14]) if len(v) > 14 else False
        vrate_f = finite_number(v[15]) if len(v) > 15 else None
        cs_raw = (v[16] if len(v) > 16 and v[16] else flt) or ""
        cs = str(cs_raw).strip().upper() or None
        on_gnd = gnd_flag or (alt_f is not None and alt_f <= 50 and (spd_f or 0) < 40)
        out.append({
            "hex": hx,
            "lat": lat_f,
            "lon": lon_f,
            "alt_baro": "ground" if on_gnd else alt_f,
            "gs": spd_f,
            "track": trk_f,
            "baro_rate": vrate_f,
            "squawk": sqk,
            "flight": cs,
            "r": reg,
            "t": atype,
            "on_ground": on_gnd,
            "seen_pos_s": 5.0,
        })
    return out


async def _fetch_nearby_merged(lat: float, lon: float, r: float, background: bool = False) -> list[dict]:
    """Merge FR24 zone feed + airplanes.live + adsb.lol + hedged FreeFlight for full coverage."""
    global _AL_LAST_TS
    dist = int(min(r, 250))

    async def _ff():
        if time.monotonic() < _FF_OPEN_UNTIL:
            return []
        async with _FF_SEM:
            res = rows_from_payload(
                await fetch_json(app.state.http, "/v1/flights/nearby", {"lat": lat, "lon": lon, "radius_nm": r}, timeout=2.2)
            )
            await asyncio.sleep(0.25)
            return res

    async def _al():
        global _AL_LAST_TS
        if background:
            async with _AL_LOCK:
                wait = 1.15 - (time.monotonic() - _AL_LAST_TS)
                if wait > 0:
                    await asyncio.sleep(wait)
                _AL_LAST_TS = time.monotonic()
        try:
            resp = await app.state.http.get(
                f"https://api.airplanes.live/v2/point/{lat:.4f}/{lon:.4f}/{dist}",
                timeout=2.5,
            )
            _AL_LAST_TS = time.monotonic()
            if resp.status_code == 200:
                return rows_from_payload(resp.json())
        except (httpx.HTTPError, ValueError):
            pass
        return []

    async def _lol():
        try:
            b = await app.state.http.get(
                f"https://api.adsb.lol/v2/point/{lat:.4f}/{lon:.4f}/{dist}",
                timeout=2.5,
            )
            if b.status_code == 200:
                return rows_from_payload(b.json())
        except (httpx.HTTPError, ValueError):
            pass
        return []

    ff_task = asyncio.create_task(_ff())
    fr24_rows, al_rows, lol_rows = await asyncio.gather(
        _fetch_fr24_bounds(lat, lon, r),
        _al(),
        _lol(),
    )

    if ff_task.done():
        ff_rows = ff_task.result()
    elif fr24_rows or al_rows or lol_rows:
        try:
            ff_rows = await asyncio.wait_for(ff_task, timeout=0.5)
        except asyncio.TimeoutError:
            ff_task.cancel()
            ff_rows = []
    else:
        ff_rows = await ff_task

    # Merge by hex: FR24 provides complete baseline coverage (including satellite/MLAT),
    # then live ADS-B feeds (airplanes.live, adsb.lol, FreeFlight) enrich fresher telemetry on top.
    by_hex: dict[str, dict] = {}
    for raw in fr24_rows + lol_rows + al_rows + ff_rows:
        hx = str(raw.get("hex") or raw.get("icao24") or "").strip().lower()
        if not hx:
            continue
        prev = by_hex.get(hx)
        if not prev:
            by_hex[hx] = raw
        else:
            prev_age = prev.get("seen_pos_s", prev.get("seen_pos")) or 999
            curr_age = raw.get("seen_pos_s", raw.get("seen_pos")) or 999
            newer, older = (raw, prev) if curr_age <= prev_age else (prev, raw)
            merged = dict(older)
            merged.update({k: v for k, v in newer.items() if v is not None})
            by_hex[hx] = merged
    return list(by_hex.values())


async def _warm_nearby_cache(lat: float, lon: float, r: float, name: str):
    rows = await _fetch_nearby_merged(lat, lon, r)
    if rows:
        snap = _snapshot_from_rows(rows, lat, lon, r, name)
        if snap["count"] > 0:
            _put_nearby_cache(lat, lon, r, snap)


def _get_nearby_cache_flex(lat: float, lon: float, r: float, max_stale_s: Optional[float] = None) -> tuple[Optional[dict], bool]:
    ttl = max_stale_s if max_stale_s is not None else _NEARBY_TTL
    prefix = f"{lat:.3f}:{lon:.3f}:"
    now_m = time.monotonic()
    with _CACHE_LOCK:
        candidates = [
            (ts, snap) for k, (ts, snap) in _NEARBY_CACHE.items()
            if k.startswith(prefix) and (now_m - ts) <= ttl and (snap.get("radius_nm") or 0) >= r
        ]
    if not candidates:
        return None, False
    candidates.sort(key=lambda x: x[0], reverse=True)
    ts, base = candidates[0]
    ac = [a for a in (base.get("aircraft") or []) if (a.get("distance_nm") or 999) <= r]
    is_stale = (now_m - ts) > _NEARBY_TTL
    return {**base, "count": len(ac), "aircraft": ac, "radius_nm": r, "source": "cache"}, is_stale


@app.get("/api/radar/airport/{code}")
async def aircraft_near_airport(
    code:      str,
    radius_nm: float = Query(50, ge=1, le=500),
):
    """Instant <2ms airport radar from warm cache, world-cache preview, or dual-feed live fetch."""
    code = code.strip().upper()
    lat = lon = name = None
    def _lookup_saved_ap():
        with Session() as db:
            ap = db.scalar(select(Airport).where(Airport.code == code))
            if ap and ap.latitude is not None:
                return ap.latitude, ap.longitude, ap.name
        return None, None, None

    lat, lon, name = await asyncio.to_thread(_lookup_saved_ap)
    if lat is None:
        lat, lon, name = resolve_airport_coords(code)
    if lat is None or lon is None:
        raise HTTPException(404, f"Could not resolve coordinates for airport {code}. "
                                 "Save it with explicit lat/lon via POST /api/airports.")
    r = _effective_radius_nm(radius_nm)

    # 1. Warm or grace-period cache hit (<1ms) — saved airports stay warm via collector()
    cached, is_stale = _get_nearby_cache_flex(lat, lon, r, max_stale_s=180.0)
    if cached and cached.get("count", 0) > 0:
        if is_stale:
            asyncio.create_task(_warm_nearby_cache(lat, lon, r, name or code))
        return {"airport": code, "name": name, **cached, "requested_radius_nm": radius_nm}

    # 2. Unsaved / cold airport: slice _WORLD_CACHE in ~2ms for instant preview while warming full local traffic
    with _CACHE_LOCK:
        w_hit = _WORLD_CACHE
    if w_hit and (time.monotonic() - w_hit[0]) <= 120.0:
        preview = []
        for a in w_hit[1].get("aircraft") or []:
            if a.get("latitude") is None or a.get("longitude") is None:
                continue
            d = haversine_nm(lat, lon, a["latitude"], a["longitude"])
            if d <= r:
                item = dict(a)
                item["distance_nm"] = round(d, 1)
                item["direction"] = compass_dir(lat, lon, a["latitude"], a["longitude"])
                item["airline"] = item.get("airline") or airline_from_callsign(item.get("callsign"))
                preview.append(item)
        if preview:
            preview.sort(key=lambda x: x["distance_nm"] or 999)
            asyncio.create_task(_warm_nearby_cache(lat, lon, r, name or code))
            return {
                "airport": code, "name": name, "count": len(preview), "aircraft": preview,
                "center": {"lat": lat, "lon": lon}, "radius_nm": r,
                "requested_radius_nm": radius_nm, "updated_at": now_utc().isoformat(),
                "source": "world_cache", "partial": True,
            }

    # 3. Cold fallback: live merged fetch (airplanes.live + adsb.lol + FreeFlight)
    rows = await _fetch_nearby_merged(lat, lon, r)
    snap = _snapshot_from_rows(rows, lat, lon, r, name or code)
    snap["source"] = "live"
    snap["radius_nm"] = r
    snap["requested_radius_nm"] = radius_nm
    if snap["count"] > 0:
        _put_nearby_cache(lat, lon, r, snap)
    return {"airport": code, "name": name, **snap}


# ──────────────────────────────────────────────────────────────────────────────
# Location endpoints
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/api/aircraft/suggest")
async def suggest_aircraft(
    q: str = Query(..., min_length=1, max_length=32),
    limit: int = Query(10, ge=1, le=25),
):
    """Instant (<5ms) type-ahead suggestions from in-memory radar caches (zero external HTTP calls)."""
    qu = q.strip().upper()
    ql = qu.lower()
    if not qu:
        return {"aircraft": []}

    seen: dict[str, tuple[int, dict]] = {}
    with _CACHE_LOCK:
        pools = []
        for _, snap in _NEARBY_CACHE.values():
            pools.append(snap.get("aircraft") or [])
        for snap in _LOCAL_CACHE.values():
            pools.append(snap.get("aircraft") or [])
        if _WORLD_CACHE:
            pools.append(_WORLD_CACHE[1].get("aircraft") or [])

    for pool in pools:
        for a in pool:
            hx = (a.get("hex") or "").lower()
            if not hx or hx in seen:
                continue
            cs = (a.get("callsign") or "").upper()
            reg = (a.get("registration") or "").upper()
            atype = (a.get("aircraft_type") or "").upper()

            if cs == qu or reg == qu or hx == ql:
                score = 0
            elif cs.startswith(qu) or reg.startswith(qu) or atype == qu:
                score = 1
            elif atype.startswith(qu) or hx.startswith(ql):
                score = 2
            elif qu in cs or qu in reg:
                score = 3
            else:
                continue
            seen[hx] = (score, a)

    ranked = sorted(seen.values(), key=lambda x: (x[0], x[1].get("distance_nm") or 9999))
    return {"aircraft": [a for _, a in ranked[:limit]]}
    
@app.get("/api/aircraft/search")
async def search_aircraft(q: str):
    """Search live aircraft — returns exact RAM hits in <2ms, else queries upstream with tight timeouts."""
    q = q.strip()
    if not q:
        return {"aircraft": []}
    if len(q) > 32 or any(ch in q for ch in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Search must be an aircraft type code, callsign, registration, or ICAO hex")

    qu = _clean_callsign_prefix(q)
    raw_u = q.upper()
    ql = q.lower()

    # 1. Check all in-memory snapshots immediately (<1ms)
    found: dict[str, dict] = {}
    exact_hit = False
    with _CACHE_LOCK:
        pools = []
        for _, snap in _NEARBY_CACHE.values():
            pools.append(snap.get("aircraft") or [])
        for snap in _LOCAL_CACHE.values():
            pools.append(snap.get("aircraft") or [])
        if _WORLD_CACHE:
            pools.append(_WORLD_CACHE[1].get("aircraft") or [])

    for pool in pools:
        for a in pool:
            hx = (a.get("hex") or "").lower()
            if not hx or hx in found:
                continue
            atype = (a.get("aircraft_type") or "").upper()
            cs = _clean_callsign_prefix(a.get("callsign") or "")
            reg = (a.get("registration") or "").upper()
            if cs in (qu, raw_u) or reg == raw_u or hx == ql:
                found[hx] = a
                exact_hit = True
            elif (
                atype == raw_u
                or (len(raw_u) >= 3 and atype.startswith(raw_u))
                or cs.startswith(qu)
            ):
                found[hx] = a

    # Fast path: exact single-aircraft match or >=15 type-code matches already in RAM -> return in <2ms!
    if exact_hit or len(found) >= 15:
        ac_list = list(found.values())[:250]
        return {"aircraft": ac_list, "count": len(ac_list), "source": "memory"}

    # 2. Upstream query with tight 1.8s timeout (respects Step 1 circuit breaker)
    async def _al_get(url: str):
        try:
            r = await app.state.http.get(url, timeout=1.8)
            if r.status_code == 200:
                return rows_from_payload(r.json())
        except (httpx.HTTPError, ValueError):
            pass
        return []

    is_hex = bool(re.fullmatch(r"[0-9a-f]{6}", ql))
    tasks = [_al_get(f"https://api.airplanes.live/v2/hex/{ql}")] if is_hex else [
        _al_get(f"https://api.airplanes.live/v2/callsign/{qu}"),
        _al_get(f"https://api.airplanes.live/v2/reg/{raw_u}"),
        _al_get(f"https://api.airplanes.live/v2/type/{raw_u}"),
    ]
    if time.monotonic() >= _FF_OPEN_UNTIL:
        tasks.append(fetch_json(app.state.http, f"/v1/aircraft/{ql}" if is_hex else f"/v1/callsign/{qu}", timeout=1.5))

    results = await asyncio.gather(*tasks, return_exceptions=True)
    for res in results:
        if isinstance(res, Exception) or not res:
            continue
        rows = rows_from_payload(res) if isinstance(res, dict) else (res if isinstance(res, list) else [])
        for raw in rows:
            a = normalize_aircraft(raw)
            if a["hex"] and a["latitude"] is not None and a["longitude"] is not None:
                a["airline"] = airline_from_callsign(a.get("callsign"))
                found.setdefault(a["hex"], a)

    # 3. Oceanic / satellite fallback via FR24 live search + clickhandler when ground feeds miss
    if not found:
        fr24_headers = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"}
        try:
            r = await app.state.http.get(
                "https://www.flightradar24.com/v1/search/web/find",
                params={"query": qu, "limit": 5},
                headers=fr24_headers,
                timeout=2.5,
            )
            if r.status_code == 200:
                for item in (r.json() or {}).get("results") or []:
                    if item.get("type") != "live":
                        continue
                    det = item.get("detail") or {}
                    lat_f = finite_number(det.get("lat"))
                    lon_f = finite_number(det.get("lon"))
                    if lat_f is None or lon_f is None:
                        continue
                    fr24_id = str(item.get("id") or "").strip()
                    hx = (det.get("hex") or fr24_id).strip().lower()
                    cs_f = (det.get("callsign") or det.get("flight") or qu).strip().upper()
                    alt_f = spd_f = trk_f = sqk_f = None

                    if fr24_id:
                        try:
                            ch = await app.state.http.get(
                                "https://data-live.flightradar24.com/clickhandler/",
                                params={"flight": fr24_id},
                                headers=fr24_headers,
                                timeout=2.2,
                            )
                            if ch.status_code == 200:
                                cdata = ch.json() or {}
                                real_hex = (cdata.get("aircraft") or {}).get("hex")
                                if real_hex:
                                    hx = str(real_hex).strip().lower()
                                trail = cdata.get("trail") or []
                                if trail:
                                    pt = trail[0]
                                    lat_f = finite_number(pt.get("lat")) or lat_f
                                    lon_f = finite_number(pt.get("lng")) or lon_f
                                    alt_f = finite_number(pt.get("alt"))
                                    spd_f = finite_number(pt.get("spd"))
                                    trk_f = finite_number(pt.get("hd"))
                        except (httpx.HTTPError, ValueError, TypeError):
                            pass

                    found[hx] = {
                        "hex": hx,
                        "callsign": cs_f,
                        "registration": det.get("reg"),
                        "aircraft_type": det.get("ac_type"),
                        "latitude": lat_f,
                        "longitude": lon_f,
                        "altitude_ft": alt_f,
                        "ground_speed_kt": spd_f,
                        "vertical_rate_fpm": None,
                        "track": trk_f,
                        "squawk": sqk_f,
                        "on_ground": (alt_f is not None and alt_f <= 100),
                        "military": False,
                        "airline": airline_from_callsign(cs_f),
                        "source": "fr24",
                    }
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            print(f"fr24 search fallback failed for {qu}: {exc}")

    ac_list = list(found.values())[:250]
    return {"aircraft": ac_list, "count": len(ac_list)}

@app.get("/api/locations")
def get_locations():
    with Session() as db:
        return [{"id": x.id, "name": x.name, "latitude": x.latitude, "longitude": x.longitude,
                 "radius_nm": x.radius_nm, "is_primary": x.is_primary}
                for x in db.scalars(select(Location).order_by(Location.id)).all()]

@app.post("/api/locations")
def add_location(body: LocationIn):
    with Session() as db:
        if body.is_primary:
            for loc in db.scalars(select(Location)).all():
                loc.is_primary = False
        loc = Location(**body.model_dump())
        db.add(loc)
        db.commit()
        db.refresh(loc)
        return {"id": loc.id, "name": loc.name, "latitude": loc.latitude,
                "longitude": loc.longitude, "radius_nm": loc.radius_nm, "is_primary": loc.is_primary}

@app.delete("/api/locations/{location_id}")
def delete_location(location_id: int):
    with Session() as db:
        loc = db.get(Location, location_id)
        if not loc:
            raise HTTPException(404, "Location not found")
        # Observations FK → locations.id; drop children first or DELETE fails
        db.query(Observation).filter(Observation.location_id == location_id).delete(
            synchronize_session=False
        )
        db.delete(loc)
        db.commit()
    with _CACHE_LOCK:
        _LOCAL_CACHE.pop(location_id, None)
    return {"deleted": True}


# ──────────────────────────────────────────────────────────────────────────────
# Aircraft / search / history / favourites / alerts
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/api/aircraft/search")
async def search_aircraft(q: str):
    q = q.strip()
    if not q:
        return {"aircraft": []}
    if len(q) > 32 or any(ch in q for ch in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Search must be a callsign or ICAO hex")
    payload = await fetch_json(app.state.http, f"/v1/callsign/{q}")
    if not payload:
        payload = await fetch_json(app.state.http, f"/v1/aircraft/{q.lower()}")
    if not payload:
        return {"aircraft": []}
    if isinstance(payload, dict) and "aircraft" in payload:
        rows = payload["aircraft"] if isinstance(payload["aircraft"], list) else [payload["aircraft"]]
    else:
        rows = [payload] if isinstance(payload, dict) else payload
    return {"aircraft": [normalize_aircraft(x) for x in rows]}

@app.get("/api/aircraft/{hex_id}/live")
async def _fetch_live_hex(hx: str) -> Optional[dict]:
    """Fetch live single-aircraft telemetry with a 1.5s micro-cache."""
    now_m = time.monotonic()
    hit = _LIVE_HEX_CACHE.get(hx)
    if hit and (now_m - hit[0]) < 1.5:
        return hit[1]

    payload = await fetch_json(app.state.http, f"/v1/aircraft/{hx}", timeout=1.5)
    rows = rows_from_payload(payload)
    if not rows:
        try:
            r = await app.state.http.get(f"https://api.airplanes.live/v2/hex/{hx}", timeout=2.0)
            if r.status_code == 200:
                rows = rows_from_payload(r.json())
        except (httpx.HTTPError, ValueError):
            pass
    if not rows:
        return None
    norm = normalize_aircraft(rows[0])
    _LIVE_HEX_CACHE[hx] = (now_m, norm)
    if len(_LIVE_HEX_CACHE) > 128:
        _LIVE_HEX_CACHE.clear()
    return norm


@app.get("/api/aircraft/{hex_id}/live")
async def aircraft_live(hex_id: str):
    """Live telemetry for one hex (HTTP fallback when SSE is inactive)."""
    hx = hex_id.strip().lower()
    if not hx or len(hx) > 16 or any(c in hx for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid ICAO hex")
    norm = await _fetch_live_hex(hx)
    if not norm:
        raise HTTPException(404, "Aircraft not found")
    return norm


@app.get("/api/stream")
async def radar_stream(
    request: Request,
    mode: str = Query("world"),
    code: Optional[str] = Query(None),
    location_id: Optional[int] = Query(None),
    lat: Optional[float] = Query(None),
    lon: Optional[float] = Query(None),
    radius_nm: float = Query(50, ge=1, le=500),
    hex: Optional[str] = Query(None),
):
    """Persistent SSE stream for live radar snapshots, selected-aircraft telemetry, and squawk alerts."""
    hx = hex.strip().lower() if hex else None
    if hx and (len(hx) > 16 or any(c in hx for c in ("/", "\\", "?", "#"))):
        hx = None

    ap_code = code.strip().upper() if code else None
    t_lat, t_lon, t_name = lat, lon, ap_code
    if mode == "airport" and ap_code:
        def _lookup_ap():
            with Session() as db:
                ap = db.scalar(select(Airport).where(Airport.code == ap_code))
                if ap and ap.latitude is not None:
                    return ap.latitude, ap.longitude, ap.name
            return None, None, None

        t_lat, t_lon, t_name = await asyncio.to_thread(_lookup_ap)
        if t_lat is None:
            t_lat, t_lon, t_name = resolve_airport_coords(ap_code)

    r_eff = _effective_radius_nm(radius_nm)
    target_key = _nearby_key(t_lat, t_lon, r_eff) if (t_lat is not None and t_lon is not None) else None

    async def event_gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=24)
        _SSE_SUBS.add(q)
        last_hex_ts = 0.0
        last_radar_ts = time.monotonic()
        last_ping_ts = time.monotonic()
        try:
            yield ": connected\n\n"

            if hx:
                live = await _fetch_live_hex(hx)
                last_hex_ts = time.monotonic()
                if live:
                    yield f"event: selected\ndata: {_sse_dumps(live)}\n\n"

            while not await request.is_disconnected():
                wait_s = 1.9 if hx else 10.0
                try:
                    ev_type, ev_data = await asyncio.wait_for(q.get(), timeout=wait_s)
                    if ev_type == "alert":
                        yield f"event: alert\ndata: {_sse_dumps(ev_data)}\n\n"
                    elif ev_type == "world" and mode == "world":
                        last_radar_ts = time.monotonic()
                        yield f"event: radar_refresh\ndata: {_sse_dumps(ev_data)}\n\n"
                    elif ev_type == "local" and mode == "local":
                        if location_id is None or ev_data.get("location_id") == location_id:
                            snap = ev_data["snapshot"]
                            last_radar_ts = time.monotonic()
                            if snap.get("count", 0) <= 400:
                                yield f"event: radar\ndata: {_sse_dumps(snap)}\n\n"
                            else:
                                yield "event: radar_refresh\ndata: {}\n\n"
                    elif ev_type == "nearby" and target_key and ev_data.get("key") == target_key:
                        if mode in ("airport", "me", "local"):
                            snap = dict(ev_data["snapshot"])
                            if ap_code:
                                snap["airport"] = ap_code
                                snap["name"] = t_name
                            last_radar_ts = time.monotonic()
                            if snap.get("count", 0) <= 400:
                                yield f"event: radar\ndata: {_sse_dumps(snap)}\n\n"
                            else:
                                yield "event: radar_refresh\ndata: {}\n\n"
                except asyncio.TimeoutError:
                    pass

                now_m = time.monotonic()

                if hx and (now_m - last_hex_ts) >= 1.9:
                    live = await _fetch_live_hex(hx)
                    last_hex_ts = time.monotonic()
                    if live:
                        yield f"event: selected\ndata: {_sse_dumps(live)}\n\n"

                if mode in ("airport", "me") and t_lat is not None and t_lon is not None:
                    if (now_m - last_radar_ts) >= max(LOCAL_POLL_SECONDS, 15):
                        last_radar_ts = now_m
                        rows = await _fetch_nearby_merged(t_lat, t_lon, r_eff, background=True)
                        if rows:
                            snap = _snapshot_from_rows(rows, t_lat, t_lon, r_eff, t_name or ap_code or "")
                            _put_nearby_cache(t_lat, t_lon, r_eff, snap)

                if (now_m - last_ping_ts) >= 15.0:
                    last_ping_ts = now_m
                    yield ": keepalive\n\n"
        finally:
            _SSE_SUBS.discard(q)

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )

_PHOTO_CACHE: dict[str, tuple[float, dict]] = {}
_PHOTO_TTL_SECONDS = 21600  # 6 hours
_ROUTE_CACHE: dict[str, tuple[float, dict]] = {}
_ROUTE_TTL_SECONDS = 3600
_AIRPORT_SEARCH_INDEX: Optional[list] = None

def _ensure_airport_index():
    """Build flat search list once from airportsdata (ICAO + IATA)."""
    global _AIRPORT_SEARCH_INDEX, _AIRPORTS_ICAO, _AIRPORTS_IATA
    if _AIRPORT_SEARCH_INDEX is not None:
        return
    out = []
    seen = set()
    try:
        import airportsdata
        if _AIRPORTS_ICAO is None:
            _AIRPORTS_ICAO = airportsdata.load("ICAO")
        if _AIRPORTS_IATA is None:
            _AIRPORTS_IATA = airportsdata.load("IATA")
        for code, rec in (_AIRPORTS_ICAO or {}).items():
            icao = (rec.get("icao") or code or "").upper()
            iata = (rec.get("iata") or "").upper()
            key = icao or iata
            if not key or key in seen:
                continue
            seen.add(key)
            out.append({
                "icao": icao or None,
                "iata": iata or None,
                "name": rec.get("name") or "",
                "city": rec.get("city") or "",
                "country": rec.get("country") or "",
                "latitude": rec.get("lat"),
                "longitude": rec.get("lon"),
            })
    except Exception as exc:
        print(f"Airport index build failed: {exc}")
        out = []
    _AIRPORT_SEARCH_INDEX = out

def _callsign_variants(cs: str) -> list[str]:
    """Handle IG01142->IGO1142, IGO611H->IGO611, IGO0903->IGO903, and 6E1142->IGO1142."""
    raw = cs.strip().upper().replace(" ", "")
    fixed = _clean_callsign_prefix(raw)
    seeds = [fixed] if fixed == raw else [fixed, raw]

    iata_to_icao = {v: k for k, v in _ICAO_TO_IATA.items()}
    m_iata = re.match(r"^([A-Z0-9]{2})(\d+[A-Z]?)$", fixed)
    if m_iata and m_iata.group(1) in iata_to_icao:
        seeds.insert(0, iata_to_icao[m_iata.group(1)] + m_iata.group(2))

    out: list[str] = []
    for s in seeds:
        if s not in out:
            out.append(s)
        if len(s) >= 4 and s[-1].isalpha() and any(c.isdigit() for c in s[:-1]):
            if s[:-1] not in out:
                out.append(s[:-1])
        m_num = re.match(r"^([A-Z]{3})0+(\d+[A-Z]?)$", s)
        if m_num:
            no_zero = m_num.group(1) + m_num.group(2)
            if no_zero not in out:
                out.append(no_zero)
            if no_zero[-1].isalpha() and no_zero[:-1] not in out:
                out.append(no_zero[:-1])
    return out


def _norm_stop(a: Optional[dict]) -> Optional[dict]:
    if not isinstance(a, dict):
        return None
    iata = (a.get("iata") or a.get("iata_code") or "").strip().upper()
    icao = (a.get("icao") or a.get("icao_code") or "").strip().upper()
    code = iata or icao
    if not code:
        return None
    lat = finite_number(a.get("latitude", a.get("lat")))
    lon = finite_number(a.get("longitude", a.get("lon")))
    name = a.get("name") or a.get("airport") or a.get("municipality")
    if lat is None or lon is None or not name or not iata:
        _ensure_airport_index()
        la, lo, nm = _lookup_airport_local(code)
        lat = lat if lat is not None else la
        lon = lon if lon is not None else lo
        name = name or nm
        if not iata and _AIRPORTS_ICAO and code in _AIRPORTS_ICAO:
            iata = (_AIRPORTS_ICAO[code].get("iata") or "").upper()
    disp = iata or code
    return {"code": disp, "icao": icao or None, "name": name or disp, "lat": lat, "lon": lon}


def _leg_dict(orig: dict, dest: dict, source: Optional[str] = None) -> dict:
    return {
        "origin": orig["code"],
        "destination": dest["code"],
        "origin_name": orig["name"] or orig["code"],
        "destination_name": dest["name"] or dest["code"],
        "route": f"{orig['code']}–{dest['code']}",
        "origin_lat": orig["lat"],
        "origin_lon": orig["lon"],
        "dest_lat": dest["lat"],
        "dest_lon": dest["lon"],
        "source": source,
    }


def _extract_legs_from_stops(stops: list[Optional[dict]], source: Optional[str] = None) -> list[dict]:
    clean = [s for s in stops if s and s.get("code")]
    return [
        _leg_dict(clean[i], clean[i + 1], source)
        for i in range(len(clean) - 1)
        if clean[i]["code"] != clean[i + 1]["code"]
    ]

def _norm_stop(a: Optional[dict]) -> Optional[dict]:
    """Normalize an airport dict from hexdb / adsbdb / FreeFlight and backfill coords from airportsdata."""
    if not isinstance(a, dict):
        return None
    iata = (a.get("iata") or a.get("iata_code") or "").strip().upper()
    icao = (a.get("icao") or a.get("icao_code") or "").strip().upper()
    code = iata or icao
    if not code:
        return None
    lat = finite_number(a.get("latitude", a.get("lat")))
    lon = finite_number(a.get("longitude", a.get("lon")))
    name = a.get("name") or a.get("airport") or a.get("municipality")
    if lat is None or lon is None or not name or not iata:
        _ensure_airport_index()
        la, lo, nm = _lookup_airport_local(code)
        lat = lat if lat is not None else la
        lon = lon if lon is not None else lo
        name = name or nm
        if not iata and _AIRPORTS_ICAO and code in _AIRPORTS_ICAO:
            iata = (_AIRPORTS_ICAO[code].get("iata") or "").upper()
    disp = iata or code
    return {"code": disp, "icao": icao or None, "name": name or disp, "lat": lat, "lon": lon}


def _leg_dict(orig: dict, dest: dict, source: Optional[str] = None) -> dict:
    return {
        "origin": orig["code"],
        "destination": dest["code"],
        "origin_name": orig["name"] or orig["code"],
        "destination_name": dest["name"] or dest["code"],
        "route": f"{orig['code']}–{dest['code']}",
        "origin_lat": orig["lat"],
        "origin_lon": orig["lon"],
        "dest_lat": dest["lat"],
        "dest_lon": dest["lon"],
        "source": source,
    }


def _extract_legs_from_stops(stops: list[Optional[dict]], source: Optional[str] = None) -> list[dict]:
    clean = [s for s in stops if s and s.get("code")]
    return [
        _leg_dict(clean[i], clean[i + 1], source)
        for i in range(len(clean) - 1)
        if clean[i]["code"] != clean[i + 1]["code"]
    ]


def _parse_hexdb_legs(data, source: Optional[str] = None) -> list[dict]:
    """Extract ordered legs from hexdb v2 (airports[]), adsbdb (midpoint), hexdb v1, or FreeFlight."""
    if not isinstance(data, dict):
        return []
    if isinstance(data.get("airports"), list) and len(data["airports"]) >= 2:
        legs = _extract_legs_from_stops([_norm_stop(x) for x in data["airports"]], source)
        if legs:
            return legs
    o = _norm_stop(data.get("origin"))
    m = _norm_stop(data.get("midpoint"))
    d = _norm_stop(data.get("destination"))
    if o and m and d:
        return _extract_legs_from_stops([o, m, d], source)
    if o and d:
        return [_leg_dict(o, d, source)]
    route_codes = data.get("route")
    if isinstance(route_codes, str) and "-" in route_codes:
        stops = [
            _norm_stop({"icao": c.strip()}) if len(c.strip()) == 4 else _norm_stop({"iata": c.strip()})
            for c in route_codes.split("-") if c.strip()
        ]
        return _extract_legs_from_stops(stops, source)
    return []


def _parse_hexdb_legs(data, source: Optional[str] = None) -> list[dict]:
    if not isinstance(data, dict):
        return []
    if isinstance(data.get("airports"), list) and len(data["airports"]) >= 2:
        legs = _extract_legs_from_stops([_norm_stop(x) for x in data["airports"]], source)
        if legs:
            return legs
    o = _norm_stop(data.get("origin"))
    m = _norm_stop(data.get("midpoint"))
    d = _norm_stop(data.get("destination"))
    if o and m and d:
        return _extract_legs_from_stops([o, m, d], source)
    if o and d:
        return [_leg_dict(o, d, source)]
    route_codes = data.get("route")
    if isinstance(route_codes, str) and "-" in route_codes:
        stops = [
            _norm_stop({"icao": c.strip()}) if len(c.strip()) == 4 else _norm_stop({"iata": c.strip()})
            for c in route_codes.split("-") if c.strip()
        ]
        return _extract_legs_from_stops(stops, source)
    return []


def _parse_hexdb_route(data) -> dict:
    legs = _parse_hexdb_legs(data)
    if legs:
        res = dict(legs[0])
        res.pop("source", None)
        return res
    return {"origin": None, "destination": None, "origin_name": None, "destination_name": None, "route": None}


def _adsbdb_as_hexdb(data):
    fr = data.get("response") if isinstance(data, dict) else None
    fr = fr.get("flightroute") if isinstance(fr, dict) else None
    if not isinstance(fr, dict) or not isinstance(fr.get("origin"), dict) or not isinstance(fr.get("destination"), dict):
        return None
    ap = lambda a: {
        "iata": a.get("iata_code"), "icao": a.get("icao_code"), "name": a.get("name"),
        "latitude": a.get("latitude"), "longitude": a.get("longitude"),
    } if isinstance(a, dict) else None
    out = {"origin": ap(fr["origin"]), "destination": ap(fr["destination"])}
    if isinstance(fr.get("midpoint"), dict):
        out["midpoint"] = ap(fr["midpoint"])
    return out

def _parse_route_payload(route_data) -> dict:
    """adsb.lol routeset row → origin/dest codes + names (aviation-monitor shape)."""
    empty = {
        "origin": None, "destination": None,
        "origin_name": None, "destination_name": None,
        "route": None,
    }
    if not isinstance(route_data, dict):
        return empty
    route_codes = route_data.get("_airport_codes_iata") or route_data.get("route")
    if not route_codes or not isinstance(route_codes, str):
        return empty
    codes = [c.strip().upper() for c in route_codes.split("-") if c.strip()]
    if len(codes) < 2:
        return empty
    origin_code, dest_code = codes[0], codes[-1]
    airports = route_data.get("_airports") or []
    

    def _name(code):
        match = next((a for a in airports if a.get("iata") == code or a.get("icao") == code), None)
        if match:
            return match.get("name") or match.get("municipality") or code
        return code

    return {
        "origin": origin_code,
        "destination": dest_code,
        "origin_name": _name(origin_code),
        "destination_name": _name(dest_code),
        "route": f"{origin_code}–{dest_code}",
    }

_AIRPORT_COMPACT_CACHE: Optional[dict] = None


@app.get("/api/airports/index")
def airports_compact_index():
    """Compact IATA airport index for 0ms client-side autocomplete (cached in browser localStorage)."""
    global _AIRPORT_COMPACT_CACHE
    if _AIRPORT_COMPACT_CACHE is None:
        _ensure_airport_index()
        rows = [
            [
                ap.get("icao") or "",
                ap.get("iata") or "",
                ap.get("name") or "",
                ap.get("city") or "",
                ap.get("country") or "",
                round(ap["latitude"], 4) if ap.get("latitude") is not None else None,
                round(ap["longitude"], 4) if ap.get("longitude") is not None else None,
            ]
            for ap in (_AIRPORT_SEARCH_INDEX or [])
            if ap.get("iata")
        ]
        _AIRPORT_COMPACT_CACHE = {"count": len(rows), "rows": rows}
    return JSONResponse(
        content=_AIRPORT_COMPACT_CACHE,
        headers={"Cache-Control": "public, max-age=86400"},
    )

@app.get("/api/airports/search")
def search_airports(q: str = Query(..., min_length=1, max_length=40), limit: int = Query(12, ge=1, le=30)):
    """Autocomplete for ICAO/IATA/name (airportsdata, local — no network)."""
    _ensure_airport_index()
    needle = q.strip().upper()
    if not needle:
        return {"airports": []}
    exact, starts, contains = [], [], []
    for ap in _AIRPORT_SEARCH_INDEX or []:  # full scan (~28k rows): exact code must outrank prefix hits like PATA for "PAT"
        icao = ap["icao"] or ""
        iata = ap["iata"] or ""
        name = (ap["name"] or "").upper()
        city = (ap["city"] or "").upper()
        if needle in (icao, iata):
            exact.append(ap)
        elif icao.startswith(needle) or iata.startswith(needle):
            starts.append(ap)
        elif needle in name or needle in city or needle in icao or needle in iata:
            contains.append(ap)
    hits = (exact + starts + contains)[:limit]
    return {"airports": hits, "count": len(hits)}

def _angle_diff(a: float, b: float) -> float:
    return abs((a - b + 180) % 360 - 180)


def _score_leg(lat, lon, track, dest_lat, dest_lon, orig_lat=None, orig_lon=None) -> Optional[float]:
    if None in (lat, lon, dest_lat, dest_lon):
        return 1.0
    d_dest = haversine_nm(lat, lon, dest_lat, dest_lon)
    hdg_err = _angle_diff(bearing_deg(lat, lon, dest_lat, dest_lon), track) if track is not None else 0.0

    if None not in (orig_lat, orig_lon):
        leg = haversine_nm(orig_lat, orig_lon, dest_lat, dest_lon)
        d_orig = haversine_nm(orig_lat, orig_lon, lat, lon)
        flown = d_orig + d_dest
        if flown > leg * 1.25 + 35:
            return None
        if track is not None and leg > 20 and d_orig > 12 and d_dest > leg:
            brg_to_orig = bearing_deg(lat, lon, orig_lat, orig_lon)
            orig_to_dest = bearing_deg(orig_lat, orig_lon, dest_lat, dest_lon)
            if _angle_diff(brg_to_orig, track) < 60 and _angle_diff(brg_to_orig, orig_to_dest) < 60:
                return None
        detour = flown / max(leg, 10.0)
    else:
        detour = 1.0

    if track is not None and d_dest >= 25 and hdg_err > 85:
        return None
    return detour + hdg_err * (0.001 if d_dest < 25 else 0.006)


def _angle_diff(a: float, b: float) -> float:
    return abs((a - b + 180) % 360 - 180)


def _score_leg(lat, lon, track, dest_lat, dest_lon, orig_lat=None, orig_lon=None) -> Optional[float]:
    if None in (lat, lon, track, dest_lat, dest_lon):
        return 1.0
    d_dest = haversine_nm(lat, lon, dest_lat, dest_lon)
    hdg_err = _angle_diff(bearing_deg(lat, lon, dest_lat, dest_lon), track)

    if None not in (orig_lat, orig_lon):
        leg = haversine_nm(orig_lat, orig_lon, dest_lat, dest_lon)
        d_orig = haversine_nm(orig_lat, orig_lon, lat, lon)
        flown = d_orig + d_dest
        if flown > leg * 1.25 + 35:
            return None
        # Reject if plane is behind origin flying TOWARD origin (e.g. COK->BLR tested against BLR->LKO)
        if leg > 20 and d_orig > 12 and d_dest > leg:
            brg_to_orig = bearing_deg(lat, lon, orig_lat, orig_lon)
            orig_to_dest = bearing_deg(orig_lat, orig_lon, dest_lat, dest_lon)
            if _angle_diff(brg_to_orig, track) < 60 and _angle_diff(brg_to_orig, orig_to_dest) < 60:
                return None
        detour = flown / max(leg, 10.0)
    else:
        detour = 1.0

    if d_dest >= 25 and hdg_err > 85:
        return None
    return detour + hdg_err * (0.001 if d_dest < 25 else 0.006)


def _route_fits_track(lat, lon, track, dest_lat, dest_lon, orig_lat=None, orig_lon=None) -> bool:
    return _score_leg(lat, lon, track, dest_lat, dest_lon, orig_lat, orig_lon) is not None

def _nearest_airport(lat: float, lon: float, max_nm: float = 15.0):
    """Closest airport with an IATA code within max_nm (airportsdata, offline)."""
    _ensure_airport_index()
    best, best_d = None, max_nm
    for ap in _AIRPORT_SEARCH_INDEX or []:
        if not ap["iata"] or ap["latitude"] is None:
            continue
        d = haversine_nm(lat, lon, ap["latitude"], ap["longitude"])
        if d < best_d:
            best, best_d = ap, d
    return best

def _track_route(hex_id: str) -> Optional[dict]:
    """Route from our own ADS-B track: dest = last low point near airport, origin = first low point.
    ponytail: heuristic, only sees flights we recorded; no schedule data."""
    since = now_utc() - timedelta(hours=12)
    with Session() as db:
        rows = db.scalars(select(Observation).where(
            Observation.hex == hex_id.lower(), Observation.observed_at >= since
        ).order_by(Observation.observed_at)).all()
    return _derive_route(rows)

def _derive_route(rows) -> Optional[dict]:
    if len(rows) < 2:
        return None
    # 12h window can hold an earlier flight (AKJ1382 landed DEL, then departed): keep only the latest takeoff onward
    for i in range(len(rows) - 1, 0, -1):
        a, b = rows[i - 1].altitude_ft, rows[i].altitude_ft
        if a is not None and b is not None and a <= 100 < b:
            rows = rows[i - 1:]
            break
    def _end(r, nb):
        # Only first/last recorded point counts: low (<3000 ft) and neighbour not lower (climbing out / descending in)
        if r.latitude is None or r.altitude_ft is None or r.altitude_ft >= 3000 or nb.altitude_ft is None:
            return None
        if nb.altitude_ft < r.altitude_ft:
            return None
        return _nearest_airport(r.latitude, r.longitude)
    origin, dest = _end(rows[0], rows[1]), _end(rows[-1], rows[-2])
    if origin and dest and origin["iata"] == dest["iata"]:
        origin = None  # ponytail: circuit/touch-and-go, not a route
    if not origin and not dest:
        return None
    return {
        "origin": origin["iata"] if origin else None,
        "destination": dest["iata"] if dest else None,
        "origin_name": origin["name"] if origin else None,
        "destination_name": dest["name"] if dest else None,
        "route": None, "source": "track",
    }

def _iata_flight_number(cs: str) -> Optional[str]:
    """Only convert pure numeric ICAO callsigns (IGO1142 -> 6E1142).
    Never convert alphanumeric ATC callsigns like QTR5B into fake flight numbers like QR5."""
    clean = _clean_callsign_prefix(cs)
    m = re.match(r"^([A-Z]{3})(\d{1,4})$", clean)
    if m and m.group(1) in _ICAO_TO_IATA:
        return f"{_ICAO_TO_IATA[m.group(1)]}{int(m.group(2))}"
    return None


async def _from_fr24_schedule(cs: str, reg: Optional[str] = None) -> list[dict]:
    """Query FR24 by tail registration FIRST (exact physical airframe, handles QTR5B / A7-BAQ),
    then fall back to IATA flight number."""
    queries: list[tuple[str, str]] = []
    if reg:
        clean_reg = reg.strip().upper()
        if re.match(r"^[A-Z0-9-]{3,10}$", clean_reg):
            queries.append(("reg", clean_reg))
    fn = _iata_flight_number(cs)
    if fn:
        queries.append(("flight", fn))
    if not queries:
        return []

    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
        "Accept": "application/json",
    }
    legs: list[dict] = []
    seen: set[tuple[str, str]] = set()

    for fetch_by, q_val in queries:
        try:
            r = await app.state.http.get(
                "https://api.flightradar24.com/common/v1/flight/list.json",
                params={"fetchBy": fetch_by, "page": 1, "limit": 10, "query": q_val},
                headers=headers,
                timeout=3.5,
            )
            if r.status_code != 200:
                continue
            rows = (((r.json() or {}).get("result") or {}).get("response") or {}).get("data") or []
            rows_sorted = sorted(
                rows,
                key=lambda item: (
                    bool(((item.get("status") or {}).get("live"))),
                    ((item.get("time") or {}).get("real") or {}).get("departure")
                    or ((item.get("time") or {}).get("scheduled") or {}).get("departure")
                    or 0,
                ),
                reverse=True,
            )
            for item in rows_sorted:
                ap = item.get("airport") or {}
                orig_raw, dest_raw = (ap.get("origin") or {}), (ap.get("destination") or {})
                o = _norm_stop({
                    "iata": (orig_raw.get("code") or {}).get("iata"),
                    "icao": (orig_raw.get("code") or {}).get("icao"),
                    "name": orig_raw.get("name"),
                    "lat": (orig_raw.get("position") or {}).get("latitude"),
                    "lon": (orig_raw.get("position") or {}).get("longitude"),
                })
                d = _norm_stop({
                    "iata": (dest_raw.get("code") or {}).get("iata"),
                    "icao": (dest_raw.get("code") or {}).get("icao"),
                    "name": dest_raw.get("name"),
                    "lat": (dest_raw.get("position") or {}).get("latitude"),
                    "lon": (dest_raw.get("position") or {}).get("longitude"),
                })
                if o and d and o["code"] != d["code"]:
                    pair = (o["code"], d["code"])
                    if pair not in seen:
                        seen.add(pair)
                        legs.append(_leg_dict(o, d, "fr24"))
            if legs:
                break
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            print(f"fr24 fallback failed for {fetch_by}={q_val}: {exc}")
    return legs


@app.get("/api/aircraft/route")
async def aircraft_route(
    callsign: str = Query(..., min_length=2, max_length=16),
    lat: Optional[float] = Query(None, ge=-90, le=90),
    lon: Optional[float] = Query(None, ge=-180, le=180),
    track: Optional[float] = Query(None, ge=0, le=360),
    hex: Optional[str] = Query(None, max_length=16),
    reg: Optional[str] = Query(None, max_length=16),
):
    cs = _clean_callsign_prefix(callsign)
    if any(c in cs for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid callsign")

    if not reg and hex:
        with Session() as db:
            ac_row = db.get(Aircraft, hex.strip().lower())
            if ac_row and ac_row.registration:
                reg = ac_row.registration

    now_ts = time.monotonic()
    cached = _ROUTE_CACHE.get(cs)
    if cached and now_ts - cached[0] < _ROUTE_TTL_SECONDS:
        bundle = cached[1]
    else:
        bundle = await _lookup_route(cs, reg=reg)
        if bundle["legs"]:
            if len(_ROUTE_CACHE) > 2000:
                _ROUTE_CACHE.clear()
            _ROUTE_CACHE[cs] = (now_ts, bundle)

    legs = bundle.get("legs") or []
    if lat is None or lon is None:
        if legs:
            return {"callsign": cs, **legs[0]}
    else:
        best_leg, best_score = None, float("inf")
        for leg in legs:
            sc = _score_leg(lat, lon, track, leg.get("dest_lat"), leg.get("dest_lon"), leg.get("origin_lat"), leg.get("origin_lon"))
            if sc is not None and sc < best_score:
                best_score, best_leg = sc, leg
        if best_leg:
            return {"callsign": cs, **best_leg}

        # Static DB route failed geometry check -> try live FR24 schedule before giving up
        if not any(l.get("source") == "fr24" for l in legs):
            fresh_legs = await _from_fr24_schedule(cs, reg=reg)
            if fresh_legs:
                bundle["legs"] = fresh_legs + legs
                _ROUTE_CACHE[cs] = (now_ts, bundle)
                for leg in fresh_legs:
                    sc = _score_leg(lat, lon, track, leg.get("dest_lat"), leg.get("dest_lon"), leg.get("origin_lat"), leg.get("origin_lon"))
                    if sc is not None and sc < best_score:
                        best_score, best_leg = sc, leg
                if best_leg:
                    return {"callsign": cs, **best_leg}

    derived = (await asyncio.to_thread(_track_route, hex)) if hex else None
    if derived:
        return {"callsign": cs, **derived, "unverified": True}

    return {"callsign": cs, "origin": None, "destination": None, "origin_name": None, "destination_name": None, "route": None, "source": None}


async def _lookup_route(cs: str, reg: Optional[str] = None) -> dict:
    variants = _callsign_variants(cs)

    async def _from_freeflight(v: str):
        return _parse_hexdb_legs(await fetch_json(app.state.http, f"/v1/route/{v}"), "freeflight")

    async def _from_adsbdb(v: str):
        try:
            r = await app.state.http.get(f"https://api.adsbdb.com/v0/callsign/{v}", timeout=3.0)
            if r.status_code == 200:
                return _parse_hexdb_legs(_adsbdb_as_hexdb(r.json()), "adsbdb")
        except (httpx.HTTPError, ValueError, TypeError):
            pass
        return []

    async def _from_hexdb_v2(v: str):
        try:
            r = await app.state.http.get(f"https://hexdb.io/api/v2/routes/{v}", timeout=3.0)
            if r.status_code == 200:
                return _parse_hexdb_legs(r.json(), "hexdb")
        except (httpx.HTTPError, ValueError, TypeError):
            pass
        return []

    async def _from_hexdb_v1(v: str):
        try:
            r = await app.state.http.get(f"https://hexdb.io/api/v1/route/iata/{v}", timeout=3.0)
            if r.status_code == 200:
                return _parse_hexdb_legs(r.json(), "hexdb_v1")
        except (httpx.HTTPError, ValueError, TypeError):
            pass
        return []

    all_legs: list[dict] = []
    seen_pairs: set[tuple[str, str]] = set()

    for v in variants:
        batches = await asyncio.gather(_from_freeflight(v), _from_adsbdb(v), _from_hexdb_v2(v), _from_hexdb_v1(v))
        for batch in sorted(batches, key=lambda b: len(b), reverse=True):
            for leg in batch:
                pair = (leg["origin"], leg["destination"])
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    all_legs.append(leg)
        if all_legs:
            break

    if not all_legs:
        for leg in await _from_fr24_schedule(variants[0], reg=reg):
            pair = (leg["origin"], leg["destination"])
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                all_legs.append(leg)

    first = all_legs[0] if all_legs else {}
    return {
        "callsign": cs,
        "origin": first.get("origin"),
        "destination": first.get("destination"),
        "origin_name": first.get("origin_name"),
        "destination_name": first.get("destination_name"),
        "route": first.get("route"),
        "source": first.get("source"),
        "legs": all_legs,
    }

@app.get("/api/aircraft/{hex_id}/photo")
async def aircraft_photo(hex_id: str, reg: Optional[str] = None):
    """Photo meta from Planespotters only (FreeFlight race made tips slower)."""
    hx = hex_id.strip().lower()
    if not hx or len(hx) > 16 or any(c in hx for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid ICAO hex")
    now_ts = time.monotonic()
    cached = _PHOTO_CACHE.get(hx)
    if cached and now_ts - cached[0] < _PHOTO_TTL_SECONDS:
        return cached[1]

    result = {
        "hex": hx, "url": None, "photographer": None,
        "registration": None, "aircraft_type": None,
        "proxy": f"/api/aircraft/{hx}/photo.jpg",
    }
    urls = [f"https://api.planespotters.net/pub/photos/hex/{hx}"]
    if reg:
        clean_reg = reg.strip().upper()
        if clean_reg and not any(c in clean_reg for c in ("/", "\\", "?", "#")):
            urls.append(f"https://api.planespotters.net/pub/photos/reg/{clean_reg}")
    for ps_url in urls:
        try:
            r = await app.state.http.get(ps_url, timeout=2.0)
            if r.status_code != 200:
                continue
            photos = (r.json() or {}).get("photos") or []
            if not photos:
                continue
            p = photos[0]
            # Small thumb first — tip paint, not gallery
            thumb = p.get("thumbnail") or p.get("thumbnail_large") or {}
            if thumb.get("src"):
                result["url"] = thumb["src"]
                result["photographer"] = p.get("photographer")
            result["registration"] = p.get("reg") or p.get("registration")
            result["aircraft_type"] = p.get("aircraft") or p.get("icao") or p.get("type")
            if result["url"]:
                break
        except (httpx.HTTPError, ValueError):
            continue

    # Don't cache empty meta long — UA/provider flaps shouldn't stick for 6h
    if result.get("url"):
        if len(_PHOTO_CACHE) > 2000:
            _PHOTO_CACHE.clear()
        _PHOTO_CACHE[hx] = (now_ts, result)
    return result

@app.get("/api/aircraft/{hex_id}/photo.jpg")
async def aircraft_photo_file(hex_id: str, reg: Optional[str] = None):
    """Proxied JPEG on disk — hover hits localhost after first fetch."""
    hx = hex_id.strip().lower()
    if not hx or len(hx) > 16 or any(c in hx for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid ICAO hex")
    path = PHOTO_DIR / f"{hx}.jpg"
    if path.exists() and path.stat().st_size > 100:
        return FileResponse(
            path, media_type="image/jpeg",
            headers={"Cache-Control": "public, max-age=86400"},
        )
    meta = await aircraft_photo(hx, reg)
    url = meta.get("url")
    if not url:
        raise HTTPException(404, "No photo")
    try:
        r = await app.state.http.get(url, timeout=4.0, follow_redirects=True)
        r.raise_for_status()
        path.write_bytes(r.content)
    except (httpx.HTTPError, OSError) as exc:
        raise HTTPException(502, f"Photo fetch failed: {exc}") from exc
    return FileResponse(
        path, media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=86400"},
    )

_TRAIL_CACHE: dict[str, tuple[float, dict]] = {}
_TRAIL_TTL = 30.0


def _lookup_pos_in_ram(hx: str) -> tuple[Optional[float], Optional[float], Optional[str]]:
    """Find an aircraft's last known lat/lon/callsign in RAM caches if not passed by client."""
    with _CACHE_LOCK:
        pools = []
        for _, snap in _NEARBY_CACHE.values():
            pools.append(snap.get("aircraft") or [])
        if _WORLD_CACHE:
            pools.append(_WORLD_CACHE[1].get("aircraft") or [])
    for pool in pools:
        for a in pool:
            if str(a.get("hex") or "").lower() == hx:
                return a.get("latitude"), a.get("longitude"), a.get("callsign")
    return None, None, None


async def _resolve_fr24_flight_id(
    hx: str,
    lat: Optional[float],
    lon: Optional[float],
    callsign: Optional[str],
) -> Optional[str]:
    """Resolve Flightradar24's internal flight ID for a live aircraft via a tight bounding box."""
    if hx.startswith("fr24-"):
        return hx[5:]
    if lat is None or lon is None:
        lat, lon, ram_cs = _lookup_pos_in_ram(hx)
        callsign = callsign or ram_cs
    if lat is None or lon is None:
        return None

    n = min(90.0, lat + 0.65)
    s = max(-90.0, lat - 0.65)
    w = max(-180.0, lon - 0.85)
    e = min(180.0, lon + 0.85)
    bounds = f"{n:.3f},{s:.3f},{w:.3f},{e:.3f}"
    url = (
        f"https://data-cloud.flightradar24.com/zones/fcgi/feed.js"
        f"?bounds={bounds}&faa=1&satellite=1&mlat=1&flarm=1&adsb=1"
        f"&gnd=1&air=1&vehicles=0&estimated=1&maxage=14400&gliders=1&stats=0"
    )
    try:
        resp = await app.state.http.get(url, headers=_FR24_HEADERS, timeout=3.5)
        if resp.status_code != 200:
            return None
        data = resp.json() or {}
    except (httpx.HTTPError, ValueError):
        return None

    cs_target = (callsign or "").strip().upper()
    cs_match: Optional[str] = None
    for k, v in data.items():
        if not isinstance(v, list) or len(v) < 6:
            continue
        v_hx = str(v[0] or "").strip().lower()
        if v_hx and v_hx == hx:
            return str(k)
        if cs_target:
            v_cs = str((v[16] if len(v) > 16 and v[16] else (v[13] if len(v) > 13 else "")) or "").strip().upper()
            if v_cs == cs_target:
                cs_match = str(k)
    return cs_match


def _parse_fr24_airport(ap: Optional[dict]) -> Optional[dict]:
    if not isinstance(ap, dict):
        return None
    code_d = ap.get("code") or {}
    pos_d = ap.get("position") or {}
    code = (code_d.get("iata") or code_d.get("icao") or "").strip().upper() or None
    lat_f = finite_number(pos_d.get("latitude"))
    lon_f = finite_number(pos_d.get("longitude"))
    if not code and (lat_f is None or lon_f is None):
        return None
    return {
        "code": code,
        "name": ap.get("name") or code,
        "lat": lat_f,
        "lon": lon_f,
    }


def _db_history_points(hx: str, hours: int) -> list[dict]:
    cutoff = now_utc() - timedelta(hours=hours)
    with Session() as db:
        rows = db.scalars(
            select(Observation)
            .where(Observation.hex == hx, Observation.observed_at >= cutoff)
            .order_by(Observation.observed_at.asc())
        ).all()
        return [
            {"lat": r.latitude, "lon": r.longitude, "alt": r.altitude_ft}
            for r in rows
            if r.latitude is not None and r.longitude is not None
        ]


@app.get("/api/aircraft/{hex_id}/trail")
async def aircraft_full_trail(
    hex_id: str,
    lat: Optional[float] = Query(None),
    lon: Optional[float] = Query(None),
    callsign: Optional[str] = Query(None),
    hours: int = Query(12, ge=1, le=72),
):
    """Full flown track from takeoff + origin/destination coords via FR24 clickhandler, with DB history fallback."""
    hx = hex_id.strip().lower()
    if not hx or len(hx) > 24 or any(c in hx for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid ICAO hex")

    now_m = time.monotonic()
    hit = _TRAIL_CACHE.get(hx)
    if hit and (now_m - hit[0]) <= _TRAIL_TTL:
        return hit[1]

    points: list[dict] = []
    origin: Optional[dict] = None
    destination: Optional[dict] = None
    source = "db"

    fr24_id = await _resolve_fr24_flight_id(hx, lat, lon, callsign)
    if fr24_id:
        try:
            r = await app.state.http.get(
                f"https://data-live.flightradar24.com/clickhandler/?version=1.5&flight={fr24_id}",
                headers=_FR24_HEADERS,
                timeout=4.0,
            )
            if r.status_code == 200:
                payload = r.json() or {}
                ap = payload.get("airport") or {}
                origin = _parse_fr24_airport(ap.get("origin"))
                destination = _parse_fr24_airport(ap.get("destination"))
                raw_trail = payload.get("trail") or []
                # FR24 returns newest -> oldest; reverse to chronological order
                for pt in reversed(raw_trail):
                    la = finite_number(pt.get("lat"))
                    lo = finite_number(pt.get("lng"))
                    if la is None or lo is None:
                        continue
                    points.append({
                        "lat": la,
                        "lon": lo,
                        "alt": finite_number(pt.get("alt")),
                    })
                if len(points) >= 2:
                    source = "fr24"
        except (httpx.HTTPError, ValueError):
            pass

    if len(points) < 2:
        points = await asyncio.to_thread(_db_history_points, hx, hours)
        source = "db"

    result = {
        "hex": hx,
        "source": source,
        "points": points,
        "origin": origin,
        "destination": destination,
    }
    _TRAIL_CACHE[hx] = (now_m, result)
    if len(_TRAIL_CACHE) > 128:
        oldest = sorted(_TRAIL_CACHE.items(), key=lambda kv: kv[1][0])[:64]
        for k, _ in oldest:
            _TRAIL_CACHE.pop(k, None)
    return result

@app.get("/api/aircraft/{hex_id}/history")
def aircraft_history(hex_id: str, hours: int = 24):
    since = now_utc() - timedelta(hours=min(max(hours, 1), max(1, RETENTION_DAYS) * 24))
    with Session() as db:
        rows = db.scalars(select(Observation).where(
            Observation.hex == hex_id.lower(), Observation.observed_at >= since
        ).order_by(Observation.observed_at)).all()
        return [{"time": x.observed_at.isoformat(), "lat": x.latitude, "lon": x.longitude,
                 "altitude_ft": x.altitude_ft, "speed_kt": x.ground_speed_kt, "track": x.track}
                for x in rows]

@app.get("/api/favorites")
def get_favorites():
    with Session() as db:
        return [{"hex": x.hex, "callsign": x.callsign, "registration": x.registration,
                 "aircraft_type": x.aircraft_type}
                for x in db.scalars(select(Aircraft).where(Aircraft.favorite.is_(True))).all()]

@app.put("/api/favorites/{hex_id}")
def set_favorite(hex_id: str, body: FavoriteIn):
    with Session() as db:
        a = db.get(Aircraft, hex_id.lower())
        if a is None:
            a = Aircraft(hex=hex_id.lower())
            db.add(a)
        a.favorite = body.favorite
        db.commit()
    return {"hex": hex_id.lower(), "favorite": body.favorite}

@app.get("/api/alerts")
def get_alerts(limit: int = 50):
    with Session() as db:
        rows = db.scalars(select(AlertEvent).order_by(desc(AlertEvent.created_at)).limit(limit)).all()
        return [{"id": x.id, "hex": x.hex, "callsign": x.callsign, "message": x.message,
                 "created_at": x.created_at.isoformat()} for x in rows]


# ──────────────────────────────────────────────────────────────────────────────
# E-ink image endpoints
# ──────────────────────────────────────────────────────────────────────────────
def _get_primary_loc():
    with Session() as db:
        return db.scalars(select(Location).order_by(desc(Location.is_primary), Location.id)).first()

def _ensure_images():
    loc = _get_primary_loc()
    if loc:
        render_eink(loc)
    return loc

_EINK_HEADERS = {"Cache-Control": "public, max-age=30"}

@app.get("/api/trmnl.json")
def trmnl_json():
    """TRMNL private-plugin poller payload (merge_variables shape from aviation-monitor)."""
    loc = _get_primary_loc()
    snap = None
    if loc:
        with _CACHE_LOCK:
            snap = _LOCAL_CACHE.get(loc.id)
        if not snap:
            snap = _get_nearby_cache(loc.latitude, loc.longitude, loc.radius_nm)
    if not snap:
        with _CACHE_LOCK:
            snap = next(iter(_LOCAL_CACHE.values()), None)
    if not snap:
        return JSONResponse(
            {"merge_variables": {"timestamp": now_utc().strftime("%H:%M"), "aircraft_count": 0, "flights": []}},
            headers={"Cache-Control": "public, max-age=15"},
        )
    return JSONResponse(
        {"merge_variables": _trmnl_merge_variables(snap)},
        headers={"Cache-Control": "public, max-age=15"},
    )

@app.get("/api/eink/current.png")
def eink_image():
    if not LATEST_IMAGE.exists():
        _ensure_images()
    if not LATEST_IMAGE.exists():
        raise HTTPException(404, "No e-ink image yet. Add a location first.")
    return FileResponse(LATEST_IMAGE, media_type="image/png", headers=_EINK_HEADERS)

@app.get("/api/eink/trmnl.png")
def trmnl_image():
    """800×480 B&W PNG for TRMNL OG e-paper / BYOD."""
    if not TRMNL_IMAGE.exists():
        _ensure_images()
    if not TRMNL_IMAGE.exists():
        raise HTTPException(404, "No TRMNL image yet. Add a location first.")
    return FileResponse(TRMNL_IMAGE, media_type="image/png", headers=_EINK_HEADERS)

@app.get("/api/eink/color.png")
def color_image():
    """1200×1600 color PNG for Seeed E1004 color e-paper display."""
    if not COLOR_IMAGE.exists():
        _ensure_images()
    if not COLOR_IMAGE.exists():
        raise HTTPException(404, "No color e-ink image yet. Add a location first.")
    return FileResponse(COLOR_IMAGE, media_type="image/png", headers=_EINK_HEADERS)

@app.post("/api/eink/render")
def eink_render():
    global _last_eink_at
    loc = _get_primary_loc()
    if not loc:
        raise HTTPException(400, "Add a location first")
    render_eink(loc)
    _last_eink_at = time.monotonic()
    return {
        "rendered": True,
        "mono_url":  "/api/eink/current.png",
        "trmnl_url": "/api/eink/trmnl.png",
        "color_url": "/api/eink/color.png",
        "trmnl_json": "/api/trmnl.json",
    }
