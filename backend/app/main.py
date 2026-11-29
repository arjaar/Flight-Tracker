"""Home Flight Radar – FastAPI backend v0.4.0

New in this version
───────────────────
• /api/radar/my-location  – live "fetch my GPS/IP location" endpoint
• /api/radar/nearby-me    – fetch aircraft within configurable radius of current location
• /api/airports           – CRUD for saved airport codes (ICAO/IATA)
• /api/radar/airport/{code} – live aircraft near an airport (radius configurable)
• /api/eink/trmnl.png     – 800×480 B&W PNG for TRMNL OG
• /api/eink/color.png     – 1200×1600 color PNG for Seeed E1004 (5-color palette)
• /api/eink/current.png   – kept as monochrome fallback
• All radii configurable from the UI (passed as query params or stored per location/airport)
"""

import asyncio
from contextlib import asynccontextmanager
import math
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional, List

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from PIL import Image, ImageDraw, ImageFont
from sqlalchemy import (
    create_engine, String, Float, Boolean, DateTime, Integer, ForeignKey,
    UniqueConstraint, desc, select, text
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

# ──────────────────────────────────────────────────────────────────────────────
# Config
# ──────────────────────────────────────────────────────────────────────────────
DATABASE_URL       = os.getenv("DATABASE_URL", "sqlite:///./flight-radar.db")
FREEFLIGHT_URL     = os.getenv("FREEFLIGHT_URL", "http://localhost:8000").rstrip("/")
LOCAL_POLL_SECONDS = int(os.getenv("LOCAL_POLL_SECONDS", "30"))
WORLD_POLL_SECONDS = int(os.getenv("WORLD_POLL_SECONDS", "900"))
RETENTION_DAYS     = int(os.getenv("RETENTION_DAYS", "7"))
EINK_WIDTH         = int(os.getenv("EINK_WIDTH", "1200"))
EINK_HEIGHT        = int(os.getenv("EINK_HEIGHT", "1600"))
EINK_RADIUS_NM     = float(os.getenv("EINK_RADIUS_NM", "30"))
# TRMNL OG: 800×480 e-paper
TRMNL_WIDTH        = int(os.getenv("TRMNL_WIDTH", "800"))
TRMNL_HEIGHT       = int(os.getenv("TRMNL_HEIGHT", "480"))

IMAGE_DIR = Path(os.getenv("IMAGE_DIR", "/app/data/images"))
IMAGE_DIR.mkdir(parents=True, exist_ok=True)
LATEST_IMAGE       = IMAGE_DIR / "current.png"
TRMNL_IMAGE        = IMAGE_DIR / "trmnl.png"
COLOR_IMAGE        = IMAGE_DIR / "color.png"

# ──────────────────────────────────────────────────────────────────────────────
# Database
# ──────────────────────────────────────────────────────────────────────────────
engine  = create_engine(DATABASE_URL, pool_pre_ping=True)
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
                "ground_speed_kt": None, "track": None, "squawk": None,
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
        "callsign":        (row.get("callsign") or "").strip() or None,
        "registration":    row.get("registration") or row.get("r") or None,
        "aircraft_type":   row.get("type") or row.get("t") or None,
        "latitude":        lat,
        "longitude":       lon,
        "altitude_ft":     finite_number(row.get("altitude_ft", row.get("alt_baro"))),
        "ground_speed_kt": finite_number(row.get("ground_speed_kt", row.get("gs"))),
        "track":           finite_number(row.get("track")),
        "squawk":          str(row.get("squawk")) if row.get("squawk") is not None else None,
        "on_ground":       bool(row.get("on_ground", False)),
        "military":        bool(row.get("military", False)),
        "distance_nm":     row.get("distance_nm"),
        "seen_pos_s":      row.get("seen_pos_s", row.get("seen_pos")),
        "position_source": row.get("position_source"),
    }

async def fetch_json(client: httpx.AsyncClient, path: str, params=None):
    try:
        r = await client.get(f"{FREEFLIGHT_URL}{path}", params=params)
        r.raise_for_status()
        return r.json()
    except (httpx.HTTPError, ValueError) as exc:
        print(f"FreeFlight request failed {path}: {exc}")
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

def save_rows(rows, location_id=None, favorites_only=False):
    stamp = now_utc()
    with Session() as db:
        for raw in rows:
            a = normalize_aircraft(raw)
            if not a["hex"] or a["latitude"] is None or a["longitude"] is None:
                continue
            try:
                lat, lon = float(a["latitude"]), float(a["longitude"])
                if not math.isfinite(lat) or not math.isfinite(lon) or not -90 <= lat <= 90 or not -180 <= lon <= 180:
                    continue
            except (TypeError, ValueError):
                continue
            existing = db.get(Aircraft, a["hex"])
            if existing is None:
                existing = Aircraft(hex=a["hex"])
                db.add(existing)
            existing.callsign     = a["callsign"]     or existing.callsign
            existing.registration = a["registration"] or existing.registration
            existing.aircraft_type= a["aircraft_type"]or existing.aircraft_type
            existing.military     = a["military"]
            existing.updated_at   = stamp
            if favorites_only and not existing.favorite:
                continue
            obs = Observation(
                hex=a["hex"], location_id=location_id, observed_at=stamp,
                latitude=lat, longitude=lon,
                altitude_ft=float(a["altitude_ft"]) if a["altitude_ft"] is not None else None,
                ground_speed_kt=float(a["ground_speed_kt"]) if a["ground_speed_kt"] is not None else None,
                track=float(a["track"]) if a["track"] is not None else None,
                squawk=str(a["squawk"]) if a["squawk"] is not None else None,
                on_ground=a["on_ground"],
            )
            db.add(obs)
            if a["squawk"] in ("7500", "7600", "7700"):
                message = f"Emergency squawk {a['squawk']}"
                recent  = db.scalar(select(AlertEvent.id).where(
                    AlertEvent.hex     == a["hex"],
                    AlertEvent.message == message,
                    AlertEvent.created_at >= stamp - timedelta(minutes=10)
                ).limit(1))
                if recent is None:
                    db.add(AlertEvent(hex=a["hex"], callsign=a["callsign"], message=message))
        try:
            db.commit()
        except Exception as exc:
            db.rollback()
            print(f"Observation transaction failed: {exc}")
            raise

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

def _query_aircraft_for_loc(loc_lat, loc_lon, radius_nm, location_id=None):
    """Return sorted list of (dist_nm, Aircraft, Observation) for a centre."""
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
    """TRMNL OG – 800×480 strict B&W e-paper PNG."""
    W, H = TRMNL_WIDTH, TRMNL_HEIGHT
    img  = Image.new("1", (W, H), 1)   # 1-bit: 1=white, 0=black
    d    = ImageDraw.Draw(img)

    font_title  = _load_font(28, bold=True)
    font_sub    = _load_font(16)
    font_body   = _load_font(13)
    font_tiny   = _load_font(11)

    aircraft = _query_aircraft_for_loc(loc.latitude, loc.longitude, loc.radius_nm, loc.id)

    # Header bar
    d.rectangle((0, 0, W, 44), fill=0)
    d.text((12, 7), "✈ FLIGHT RADAR", fill=1, font=font_title)
    ts = now_utc().strftime("%H:%M UTC")
    d.text((W-85, 14), ts, fill=1, font=font_sub)

    d.line((0, 44, W, 44), fill=0, width=2)

    # Radar scope – left half
    cx, cy = 190, 270
    scope_r = 180
    for frac in (0.33, 0.67, 1.0):
        rr = int(scope_r*frac)
        d.ellipse((cx-rr, cy-rr, cx+rr, cy+rr), outline=0, width=1)
    d.line((cx-scope_r, cy, cx+scope_r, cy), fill=0, width=1)
    d.line((cx, cy-scope_r, cx, cy+scope_r), fill=0, width=1)
    d.ellipse((cx-5, cy-5, cx+5, cy+5), fill=0)

    # Location label below scope
    d.text((cx-70, cy+scope_r+6), f"{loc.name[:14]}  {loc.radius_nm:g} NM", fill=0, font=font_tiny)

    for dist, a, o in aircraft:
        brg = bearing_deg(loc.latitude, loc.longitude, o.latitude, o.longitude)
        rr  = min(scope_r, scope_r * dist / max(loc.radius_nm, 1))
        ang = math.radians(brg)
        px  = cx + rr*math.sin(ang)
        py  = cy - rr*math.cos(ang)
        d.ellipse((px-4, py-4, px+4, py+4), fill=0)

    # Divider
    d.line((cx+scope_r+14, 50, cx+scope_r+14, H-10), fill=0, width=1)

    # Aircraft table – right panel
    tx = cx + scope_r + 24
    d.text((tx, 52), f"AIRCRAFT IN RANGE: {len(aircraft)}", fill=0, font=font_sub)
    d.line((tx, 72, W-10, 72), fill=0, width=1)

    hdr = f"{'CALLSIGN':<10} {'NM':>5} {'ALT':>7} {'KT':>5}"
    d.text((tx, 76), hdr, fill=0, font=font_tiny)

    row_y = 92
    row_h = 18
    for dist, a, o in aircraft[:18]:
        if row_y + row_h > H - 20:
            break
        cs  = (a.callsign or a.registration or a.hex).upper()[:9]
        alt = f"{int(o.altitude_ft):,}" if o.altitude_ft is not None else "—"
        spd = f"{int(o.ground_speed_kt)}" if o.ground_speed_kt is not None else "—"
        line = f"{cs:<10} {dist:>5.1f} {alt:>7} {spd:>5}"
        d.text((tx, row_y), line, fill=0, font=font_tiny)
        row_y += row_h

    # Footer
    d.line((0, H-18, W, H-18), fill=0, width=1)
    d.text((12, H-16), f"HOME FLIGHT RADAR  |  {loc.name}  |  {now_utc().strftime('%Y-%m-%d %H:%M UTC')}", fill=0, font=font_tiny)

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


# ──────────────────────────────────────────────────────────────────────────────
# Background collector
# ──────────────────────────────────────────────────────────────────────────────
async def collector():
    await asyncio.sleep(5)
    async with httpx.AsyncClient() as client:
        last_world = 0.0
        last_prune = 0.0
        while True:
            try:
                with Session() as db:
                    locations  = db.scalars(select(Location).order_by(desc(Location.is_primary), Location.id)).all()
                    airports   = db.scalars(select(Airport).where(Airport.enabled.is_(True))).all()
                    favorites  = set(db.scalars(select(Aircraft.hex).where(Aircraft.favorite.is_(True))).all())

                # Poll each saved location
                for loc in locations:
                    payload = await fetch_json(client, "/v1/flights/nearby", {
                        "lat": loc.latitude, "lon": loc.longitude, "radius_nm": loc.radius_nm
                    })
                    save_rows(rows_from_payload(payload), location_id=loc.id)

                # Poll each enabled airport (using its cached coords)
                for ap in airports:
                    if ap.latitude is not None and ap.longitude is not None:
                        payload = await fetch_json(client, "/v1/flights/nearby", {
                            "lat": ap.latitude, "lon": ap.longitude, "radius_nm": ap.radius_nm
                        })
                        save_rows(rows_from_payload(payload), location_id=None)

                # Worldwide favourites snapshot
                loop_time = asyncio.get_running_loop().time()
                if loop_time - last_world >= WORLD_POLL_SECONDS:
                    payload    = await fetch_json(client, "/v1/flights/world")
                    world_rows = rows_from_payload(payload)
                    if favorites and world_rows:
                        filtered = [r for r in world_rows
                                    if str(r.get("hex") or r.get("icao24") or "").lower() in favorites]
                        save_rows(filtered, location_id=None, favorites_only=True)
                    last_world = loop_time

                # Render e-ink images
                if locations:
                    primary = next((l for l in locations if l.is_primary), locations[0])
                    await asyncio.to_thread(render_eink, primary)

                # Prune hourly
                if loop_time - last_prune >= 3600:
                    prune_retained_data()
                    last_prune = loop_time

            except Exception as exc:
                print(f"Collector loop error: {exc}")
            await asyncio.sleep(max(LOCAL_POLL_SECONDS, 15))


# ──────────────────────────────────────────────────────────────────────────────
# App setup
# ──────────────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(engine)
    # Add airports table if upgrading from older schema
    with engine.connect() as conn:
        try:
            conn.execute(text("SELECT 1 FROM airports LIMIT 1"))
        except Exception:
            Base.metadata.create_all(engine)
    app.state.http = httpx.AsyncClient(timeout=httpx.Timeout(25, connect=5))
    task = asyncio.create_task(collector(), name="flight-data-collector")
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.state.http.aclose()

app = FastAPI(title="Home Flight Radar", version="0.4.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="/app/static"), name="static")


# ──────────────────────────────────────────────────────────────────────────────
# Core routes
# ──────────────────────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
def index():
    return FileResponse("/app/static/index.html")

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
async def world(limit: int = Query(15000, ge=1, le=20000)):
    payload = await fetch_json(app.state.http, "/v1/flights/world")
    if payload is None:
        raise HTTPException(503, "FreeFlight world data unavailable")
    rows       = rows_from_payload(payload)
    normalized = [normalize_aircraft(x) for x in rows[:limit]]
    return {"count": len(rows), "aircraft": normalized,
            "source": "FreeFlight world snapshot", "updated_at": now_utc().isoformat()}

@app.get("/api/radar/nearby")
async def nearby(
    lat:       float = Query(ge=-90, le=90),
    lon:       float = Query(ge=-180, le=180),
    radius_nm: float = Query(50, ge=1, le=500),
):
    payload = await fetch_json(app.state.http, "/v1/flights/nearby",
                               {"lat": lat, "lon": lon, "radius_nm": radius_nm})
    if payload is None:
        raise HTTPException(503, "FreeFlight nearby data unavailable")
    return payload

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
    """Live aircraft within radius_nm of the supplied coordinates (browser geolocation or IP)."""
    payload = await fetch_json(app.state.http, "/v1/flights/nearby",
                               {"lat": lat, "lon": lon, "radius_nm": radius_nm})
    if payload is None:
        raise HTTPException(503, "FreeFlight nearby data unavailable")
    rows = rows_from_payload(payload)
    ac   = []
    for row in rows:
        a = normalize_aircraft(row)
        if a["latitude"] is not None and a["longitude"] is not None:
            a["distance_nm"] = round(haversine_nm(lat, lon, a["latitude"], a["longitude"]), 1)
            ac.append(a)
    ac.sort(key=lambda x: x["distance_nm"] or 999)
    return {"count": len(ac), "aircraft": ac, "center": {"lat": lat, "lon": lon},
            "radius_nm": radius_nm, "updated_at": now_utc().isoformat()}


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
    except Exception:
        return None, None, None
    rec = _AIRPORTS_ICAO.get(code) or _AIRPORTS_IATA.get(code)
    if rec:
        return rec.get("lat"), rec.get("lon"), rec.get("name")
    return None, None, None

async def resolve_airport_coords(code: str):
    """Resolve (lat, lon, name) from local DB, airportsdata, or FreeFlight."""
    lat, lon, name = _lookup_airport_local(code)
    if lat is not None and lon is not None:
        return lat, lon, name
    payload = await fetch_json(app.state.http, f"/v1/airport/{code}")
    if payload and isinstance(payload, dict):
        lat = payload.get("lat") or payload.get("latitude")
        lon = payload.get("lon") or payload.get("longitude")
        name = payload.get("name")
    return lat, lon, name

@app.post("/api/airports")
async def add_airport(body: AirportIn):
    code = body.code.strip().upper()
    lat, lon, resolved_name = body.latitude, body.longitude, None
    if lat is None or lon is None:
        lat, lon, resolved_name = await resolve_airport_coords(code)
    with Session() as db:
        existing = db.scalar(select(Airport).where(Airport.code == code))
        if existing:
            raise HTTPException(409, f"Airport {code} already saved")
        ap = Airport(code=code, name=body.name or resolved_name, latitude=lat, longitude=lon,
                     radius_nm=body.radius_nm, enabled=body.enabled)
        db.add(ap)
        db.commit()
        db.refresh(ap)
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

@app.get("/api/radar/airport/{code}")
async def aircraft_near_airport(
    code:      str,
    radius_nm: float = Query(50, ge=1, le=500),
):
    """Live aircraft near an airport code (ICAO preferred, IATA accepted)."""
    code = code.strip().upper()
    lat = lon = name = None
    with Session() as db:
        ap = db.scalar(select(Airport).where(Airport.code == code))
        if ap and ap.latitude is not None:
            lat, lon, name = ap.latitude, ap.longitude, ap.name
    if lat is None:
        lat, lon, name = await resolve_airport_coords(code)
    if lat is None or lon is None:
        raise HTTPException(404, f"Could not resolve coordinates for airport {code}. "
                                 "Save it with explicit lat/lon via POST /api/airports.")
    nearby_payload = await fetch_json(app.state.http, "/v1/flights/nearby",
                                      {"lat": lat, "lon": lon, "radius_nm": radius_nm})
    rows = rows_from_payload(nearby_payload or {})
    ac   = []
    for row in rows:
        a = normalize_aircraft(row)
        if a["latitude"] is not None and a["longitude"] is not None:
            a["distance_nm"] = round(haversine_nm(lat, lon, a["latitude"], a["longitude"]), 1)
            ac.append(a)
    ac.sort(key=lambda x: x["distance_nm"] or 999)
    return {"airport": code, "name": name, "count": len(ac), "aircraft": ac,
            "center": {"lat": lat, "lon": lon}, "radius_nm": radius_nm,
            "updated_at": now_utc().isoformat()}


# ──────────────────────────────────────────────────────────────────────────────
# Location endpoints
# ──────────────────────────────────────────────────────────────────────────────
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
        db.delete(loc)
        db.commit()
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

_PHOTO_CACHE: dict[str, tuple[float, dict]] = {}
_PHOTO_TTL_SECONDS = 21600  # 6 hours

@app.get("/api/aircraft/{hex_id}/photo")
async def aircraft_photo(hex_id: str, reg: Optional[str] = None):
    """Fetch aircraft photo thumbnail (cached 6h) from FreeFlight or Planespotters."""
    hx = hex_id.strip().lower()
    if not hx or len(hx) > 16 or any(c in hx for c in ("/", "\\", "?", "#")):
        raise HTTPException(422, "Invalid ICAO hex")
    now_ts = asyncio.get_running_loop().time()
    cached = _PHOTO_CACHE.get(hx)
    if cached and now_ts - cached[0] < _PHOTO_TTL_SECONDS:
        return cached[1]

    result = {"hex": hx, "url": None, "photographer": None}
    # 1. Try FreeFlight aircraft info if available
    ff = await fetch_json(app.state.http, f"/v1/aircraft/{hx}/info")
    if isinstance(ff, dict):
        url = ff.get("photo_url") or ff.get("image_url") or ff.get("thumbnail")
        if url:
            result["url"] = url
            result["photographer"] = ff.get("photographer")

    # 2. Fall back to Planespotters public API by hex (then registration)
    if not result["url"]:
        ps_urls = [f"https://api.planespotters.net/pub/photos/hex/{hx}"]
        if reg:
            clean_reg = reg.strip().upper()
            if clean_reg and not any(c in clean_reg for c in ("/", "\\", "?", "#")):
                ps_urls.append(f"https://api.planespotters.net/pub/photos/reg/{clean_reg}")
        for ps_url in ps_urls:
            try:
                r = await app.state.http.get(ps_url, timeout=4.0)
                if r.status_code == 200:
                    photos = (r.json() or {}).get("photos") or []
                    if photos:
                        p = photos[0]
                        thumb = p.get("thumbnail_large") or p.get("thumbnail") or {}
                        if thumb.get("src"):
                            result["url"] = thumb["src"]
                            result["photographer"] = p.get("photographer")
                            break
            except (httpx.HTTPError, ValueError):
                pass

    if len(_PHOTO_CACHE) > 2000:
        _PHOTO_CACHE.clear()
    _PHOTO_CACHE[hx] = (now_ts, result)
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

@app.get("/api/eink/current.png")
def eink_image():
    if not LATEST_IMAGE.exists():
        _ensure_images()
    if not LATEST_IMAGE.exists():
        raise HTTPException(404, "No e-ink image yet. Add a location first.")
    return FileResponse(LATEST_IMAGE, media_type="image/png", headers={"Cache-Control": "no-store"})

@app.get("/api/eink/trmnl.png")
def trmnl_image():
    """800×480 B&W PNG for TRMNL OG e-paper device."""
    if not TRMNL_IMAGE.exists():
        _ensure_images()
    if not TRMNL_IMAGE.exists():
        raise HTTPException(404, "No TRMNL image yet. Add a location first.")
    return FileResponse(TRMNL_IMAGE, media_type="image/png", headers={"Cache-Control": "no-store"})

@app.get("/api/eink/color.png")
def color_image():
    """1200×1600 color PNG for Seeed E1004 color e-paper display."""
    if not COLOR_IMAGE.exists():
        _ensure_images()
    if not COLOR_IMAGE.exists():
        raise HTTPException(404, "No color e-ink image yet. Add a location first.")
    return FileResponse(COLOR_IMAGE, media_type="image/png", headers={"Cache-Control": "no-store"})

@app.post("/api/eink/render")
def eink_render():
    loc = _get_primary_loc()
    if not loc:
        raise HTTPException(400, "Add a location first")
    render_eink(loc)
    return {
        "rendered": True,
        "mono_url":  "/api/eink/current.png",
        "trmnl_url": "/api/eink/trmnl.png",
        "color_url": "/api/eink/color.png",
    }
