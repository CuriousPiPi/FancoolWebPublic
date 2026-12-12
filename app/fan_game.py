"""Server-owned fan challenge wallet and equipment.

Register ``bp`` after ``setup(engine_obj, logger_obj)``. Schema creation is
deliberately manual: see docs/FAN_CHALLENGE.md for the required SQL scripts.

Reports are observations, not proof of human input or a physics simulation.
The 30,000 RPM safety envelope deliberately permits hard-edge impulses;
friction-only acceleration limits would reject real demo collisions. Forward
income is limited to 3,000 RPM and *server elapsed time*, not a daily cap.
Within this envelope forged observations remain possible; isTrusted is only
a client deterrent. Rejections and timing anomalies are ledger risks, not bans.
"""

import hashlib
import hmac
import io
import json
import logging
import math
import secrets
import threading
import time
import uuid
import zipfile
from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from urllib.parse import urlsplit

from flask import Blueprint, current_app, request, send_file, session
from sqlalchemy import (
    BigInteger, Column, Float, ForeignKey, Integer, MetaData, String, Table,
    Text, UniqueConstraint, case, func, insert, select, update,
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.dialects.mysql import MEDIUMTEXT

from app import user_activity
from app.common_utils import make_error_response, make_success_response

bp = Blueprint("fan_game", __name__)
_engine = None
_debug_access_checker = None
_logger = logging.getLogger(__name__)
CATALOG = json.loads(Path(__file__).with_name("fan_game_catalog.json").read_text(encoding="utf-8"))
_priced_catalogs = {}
_records_cache = OrderedDict()
_records_lock = threading.Lock()
RECORDS_CACHE_SECONDS = 5
RECORDS_CACHE_CAPACITY = 256
SHANGHAI = timezone(timedelta(hours=8))
MAX_BODY = 32768
MAX_DEBUG_BODY = 2 * 1024 * 1024
MAX_RPM = 30000
IDLE_MS = 60000
MAX_OBSERVATION_DELAY_MS = 5000
CLIENT_PROTOCOL = "2"
FINGER_COUNT = CATALOG["player"]["dailyFingerCount"]
MAX_FINGER_COUNT = 9007199254740991
BRUISE_MS = CATALOG["player"]["bruiseMs"]
metadata = MetaData()


def parse_finger_count(value):
    text = str(value).strip()
    if not text or not text.isascii() or not text.isdecimal():
        raise ValueError("FAN_GAME_DAILY_FINGER_COUNT must be a nonnegative integer")
    count = int(text)
    if count > MAX_FINGER_COUNT:
        raise ValueError("FAN_GAME_DAILY_FINGER_COUNT exceeds the JavaScript safe integer limit")
    return count


def _finger_count():
    return parse_finger_count(current_app.config.get("FAN_GAME_DAILY_FINGER_COUNT", FINGER_COUNT))


players = Table(
    "mini_game_player", metadata,
    Column("uid", String(64), primary_key=True),
    Column("site_host", String(253), nullable=False),
    Column("user_identifier", String(64), nullable=False),
    Column("balance_milli", BigInteger, nullable=False),
    Column("income_milli", BigInteger, nullable=False),
    Column("income_carry", String(64), nullable=False),
    Column("total_turns", Float, nullable=False),
    Column("reverse_turns", Float, nullable=False, server_default="0"),
    Column("best_rpm", Float, nullable=False),
    Column("best_airflow", Float, nullable=False),
    Column("revision", BigInteger, nullable=False),
    Column("state_json", Text, nullable=False),
    Column("created_ms", BigInteger, nullable=False),
    Column("updated_ms", BigInteger, nullable=False),
    UniqueConstraint("site_host", "user_identifier"),
)
inventory = Table(
    "mini_game_inventory", metadata,
    Column("uid", String(64), ForeignKey(players.c.uid), primary_key=True),
    Column("type", String(16), primary_key=True),
    Column("item_id", String(32), primary_key=True),
    Column("state_json", Text, nullable=False),
    Column("updated_ms", BigInteger, nullable=False),
)
play_sessions = Table(
    "mini_game_session", metadata,
    Column("session_id", String(36), primary_key=True),
    Column("uid", String(64), ForeignKey(players.c.uid), nullable=False, index=True),
    Column("revision", BigInteger, nullable=False),
    Column("catalog_version", String(64), nullable=False),
    Column("seq", Integer, nullable=False),
    Column("active", Integer, nullable=False),
    Column("started_ms", BigInteger, nullable=False),
    Column("last_report_ms", BigInteger, nullable=False),
    Column("reported_ms", Float, nullable=False),
    Column("credited_ms", Float, nullable=False),
    Column("state_json", Text, nullable=False),
)
events = Table(
    "mini_game_event", metadata,
    Column("event_id", String(36), primary_key=True),
    Column("uid", String(64), ForeignKey(players.c.uid), nullable=False),
    Column("idempotency_key", String(36), nullable=False),
    Column("session_id", String(36), ForeignKey(play_sessions.c.session_id)),
    Column("seq", Integer),
    Column("action", String(32), nullable=False),
    Column("fingerprint", String(64), nullable=False),
    Column("delta_milli", BigInteger, nullable=False),
    Column("balance_milli", BigInteger, nullable=False),
    Column("status_code", Integer, nullable=False),
    Column("result_json", Text, nullable=False),
    Column("request_json", Text, nullable=False),
    Column("risk_json", Text, nullable=False),
    Column("created_ms", BigInteger, nullable=False),
    UniqueConstraint("uid", "idempotency_key"),
    UniqueConstraint("session_id", "seq"),
)
daily_stats = Table(
    "mini_game_daily", metadata,
    Column("uid", String(64), ForeignKey(players.c.uid), primary_key=True),
    Column("day", String(10), primary_key=True),
    Column("income_milli", BigInteger, nullable=False),
    Column("income_carry", String(64), nullable=False),
    Column("turns", Float, nullable=False),
    Column("max_rpm", Float, nullable=False),
    Column("max_airflow", Float, nullable=False),
    Column("fingers_used", BigInteger, nullable=False, server_default="0"),
    Column("updated_ms", BigInteger, nullable=False),
)

challenge_logs = Table(
    "mini_game_challenge", metadata,
    Column("challenge_id", String(36), primary_key=True),
    Column("uid", String(64), ForeignKey(players.c.uid), nullable=False),
    Column("session_id", String(36), ForeignKey(play_sessions.c.session_id), nullable=False),
    Column("challenge_type", String(16), nullable=False),
    Column("material", String(32)),
    Column("bearing", String(32)),
    Column("hand", String(32)),
    Column("powder_durability", Float),
    Column("status", String(16), nullable=False),
    Column("started_ms", BigInteger, nullable=False),
    Column("ready_ms", BigInteger),
    Column("ended_ms", BigInteger),
    Column("duration_ms", Float, nullable=False),
    Column("score", Float, nullable=False),
    Column("peak_rpm", Float, nullable=False),
    Column("last_rpm", Float),
    Column("peak_airflow", Float, nullable=False),
    Column("airflow_ft3", Float, nullable=False),
    Column("earned_milli", BigInteger, nullable=False),
    Column("turns", Float, nullable=False),
    Column("broken_json", Text, nullable=False),
    Column("updated_ms", BigInteger, nullable=False),
)


debug_logs = Table(
    "mini_game_debug_log", metadata,
    Column("log_id", String(36), primary_key=True),
    Column("uid", String(64), nullable=False),
    Column("site_host", String(253), nullable=False),
    Column("source", String(16), nullable=False),
    Column("user_agent", String(1024), nullable=False),
    Column("message", String(512), nullable=False),
    Column("log_json", Text().with_variant(MEDIUMTEXT(), "mysql"), nullable=False),
    Column("created_ms", BigInteger, nullable=False, index=True),
)


def setup(engine_obj, logger_obj, debug_access_checker=None):
    global _engine, _logger, _debug_access_checker
    _engine, _logger = engine_obj, logger_obj
    _debug_access_checker = debug_access_checker
    with _records_lock:
        _records_cache.clear()


def _now_ms():
    return int(time.time() * 1000)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _date(ms):
    return datetime.fromtimestamp(ms / 1000, SHANGHAI).date().isoformat()


def _scoped_uid(site_host, uid):
    return hashlib.sha256(_json([site_host, uid]).encode("utf-8")).hexdigest()


class GameError(Exception):
    def __init__(self, code, message, status=400):
        self.code, self.message, self.status = code, message, status


class RateLimiter:
    """Fixed-size UID/IP windows; saturation rejects instead of evicting live keys."""

    def __init__(self, capacity=8192):
        self.capacity = capacity
        self.entries = OrderedDict()
        self.lock = threading.Lock()

    def allow(self, keys, now):
        with self.lock:
            expired = [key for key, (start, _) in self.entries.items() if now - start >= 60]
            for key in expired:
                del self.entries[key]
            new = sum(key not in self.entries for key, _ in keys)
            if len(self.entries) + new > self.capacity:
                return False
            if any(self.entries.get(key, (now, 0))[1] >= limit for key, limit in keys):
                return False
            for key, _ in keys:
                start, count = self.entries.get(key, (now, 0))
                self.entries[key] = (start, count + 1)
            return True


_limiter = RateLimiter()
_debug_log_limiter = RateLimiter()
# MySQL row locks are authoritative across workers. SQLite has no FOR UPDATE;
# bounded stripes serialize tests/local requests without unbounded lock allocation.
_stripes = [threading.RLock() for _ in range(128)]


def _price_multiplier():
    try:
        value = Decimal(str(current_app.config.get("FAN_GAME_PRICE_MULTIPLIER", 1)))
    except (ArithmeticError, TypeError, ValueError):
        return Decimal(1)
    return value if value.is_finite() and value > 0 else Decimal(1)


def physics_engine():
    value = current_app.config.get("FAN_GAME_ENGINE", "physx")
    if value not in ("physx", "legacy"):
        raise ValueError("FAN_GAME_ENGINE must be physx or legacy")
    return value


def _catalog():
    """Catalog with every ft³ cost scaled and rounded up to a whole coin."""
    factor = _price_multiplier()
    engine = physics_engine()
    cache_key = (factor, engine)
    cached = _priced_catalogs.get(cache_key)
    if cached is not None:
        return cached

    def scale(cost):
        return int((Decimal(str(cost)) * factor).to_integral_value(rounding=ROUND_CEILING))

    priced = json.loads(json.dumps(CATALOG))
    priced["physicsEngine"] = engine
    if engine == "physx":
        priced["physics"].update(priced["physicsProfiles"]["physx"])
        priced["version"] += "+physics-physx-v1"
    if factor != 1:
        priced["version"] += f"+price-{format(factor.normalize(), 'f')}"
    for group in ("materials", "bearings", "hands", "consumables"):
        for item in priced[group].values():
            if "price" in item:
                item["price"] = scale(item["price"])
            if "replaceCost" in item:
                item["replaceCost"] = scale(item["replaceCost"])
            if "damageReplaceCost" in item:
                item["damageReplaceCost"] = scale(item["damageReplaceCost"])
            if "service" in item:
                item["service"]["cost"] = scale(item["service"]["cost"])
    _priced_catalogs[cache_key] = priced
    return priced


def _origin(url):
    try:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname or parts.username or parts.password:
            return None
        return parts.scheme, parts.hostname.lower(), parts.port or (443 if parts.scheme == "https" else 80)
    except (TypeError, ValueError):
        return None


@bp.before_request
def _gate():
    if not current_app.config.get("FAN_GAME_ENABLED", False):
        return make_error_response("NOT_FOUND", "Fan challenge is disabled", 404)
    debug_endpoint = request.endpoint in ("fan_game.upload_debug_log", "fan_game.export_debug_logs")
    if debug_endpoint and not current_app.config.get("FAN_GAME_DEBUG_LOG_UPLOAD", False):
        return make_error_response("NOT_FOUND", "Debug log upload is disabled", 404)
    if (request.endpoint not in ("fan_game.debug_log_config", "fan_game.upload_debug_log", "fan_game.export_debug_logs")
            and request.headers.get("X-Fan-Game-Protocol") != CLIENT_PROTOCOL):
        response = make_error_response("CLIENT_UPDATE_REQUIRED", "游戏已更新，请刷新页面后重新连接。", 426)
        response.headers["X-Fan-Game-Required-Protocol"] = CLIENT_PROTOCOL
        response.headers["Cache-Control"] = "no-store"
        return response
    if request.method == "POST":
        origin = request.headers.get("Origin")
        source = origin if origin is not None else request.headers.get("Referer")
        if _origin(source) is None or _origin(source) != _origin(request.host_url):
            return make_error_response("INVALID_ORIGIN", "Same-origin request required", 403)
        token = session.get("fan_game_csrf")
        supplied = request.headers.get("X-CSRF-Token", "")
        if not token or not supplied.isascii() or not hmac.compare_digest(token, supplied):
            return make_error_response("INVALID_CSRF", "Refresh challenge state first", 403)
        if not request.is_json:
            return make_error_response("INVALID_JSON", "JSON object required", 400)
        max_body = MAX_DEBUG_BODY if debug_endpoint else MAX_BODY
        if request.content_length is not None and request.content_length > max_body:
            return make_error_response("BODY_TOO_LARGE", f"Maximum body is {max_body} bytes", 413)
        # Bounded read also covers requests lacking a Content-Length.
        raw = request.stream.read(max_body + 1)
        if len(raw) > max_body:
            return make_error_response("BODY_TOO_LARGE", f"Maximum body is {max_body} bytes", 413)
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeDecodeError, RecursionError):
            return make_error_response("INVALID_JSON", "JSON object required", 400)
        if not isinstance(payload, dict):
            return make_error_response("INVALID_JSON", "JSON object required", 400)
        pending = [(payload, 0)]
        while pending:
            value, depth = pending.pop()
            max_depth = 32 if debug_endpoint else 16
            if depth > max_depth:
                return make_error_response("INVALID_JSON", f"Maximum JSON nesting is {max_depth}", 400)
            if isinstance(value, dict):
                pending.extend((child, depth + 1) for child in value.values())
            elif isinstance(value, list):
                pending.extend((child, depth + 1) for child in value)
        request.fan_game_payload = payload
    uid = user_activity.get_or_create_user_identifier()
    host = user_activity._visit_host()
    if len(host) > 253:
        return make_error_response("INVALID_HOST", "Host is too long", 400)
    request.fan_game_uid = _scoped_uid(host, uid)
    request.fan_game_user_identifier = uid
    request.fan_game_site_host = host
    if not _limiter.allow(
        [("uid:" + uid, 90), ("ip:" + (request.remote_addr or "unknown"), 300)],
        time.monotonic(),
    ):
        return make_error_response("RATE_LIMITED", "Try again later", 429)


def _locked(conn, statement):
    if conn.dialect.name != "sqlite":
        statement = statement.with_for_update()
    return conn.execute(statement).mappings().first()


def _item_default(kind):
    if kind == "material":
        return {"broken": []}
    if kind == "bearing":
        return {"turns": 0}
    return {"durability": 100, "contact_seconds": 0}


def _player(conn, uid, now, site_host, user_identifier):
    defaults = dict(
        uid=uid, site_host=site_host, user_identifier=user_identifier,
        balance_milli=0, income_milli=0, income_carry="0",
        total_turns=0, reverse_turns=0, best_rpm=0, best_airflow=0, revision=0, created_ms=now, updated_ms=now,
        state_json=_json(dict(material="print3d", bearing="sleeve", hand="hand",
                              sweat=0, sweatRestAt=now, powderDurability=0,
                              fingerCount=_finger_count(), fingerLimit=_finger_count(),
                              fingerDate=_date(now), bruiseUntil=0,
                              printReadyAt=now + CATALOG["materials"]["print3d"]["printSeconds"] * 1000)),
    )
    # An upsert locks/initializes the parent before any session or inventory row.
    if conn.dialect.name == "mysql":
        from sqlalchemy.dialects.mysql import insert as mysql_insert
        stmt = mysql_insert(players).values(**defaults)
        conn.execute(stmt.on_duplicate_key_update(uid=stmt.inserted.uid))
    elif conn.dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert as sqlite_insert
        conn.execute(sqlite_insert(players).values(**defaults).on_conflict_do_nothing())
    else:
        raise RuntimeError("Fan challenge supports MySQL and SQLite only")
    p = dict(_locked(conn, select(players).where(players.c.uid == uid)))
    p["extra"] = json.loads(p["state_json"])
    before_powder = p["extra"].get("powderDurability")
    p["extra"].setdefault("powderDurability", 0)
    p["extra"]["powderDurability"] = min(
        p["extra"]["powderDurability"], CATALOG["consumables"]["powder"]["maxDurability"])
    p["extra"].pop("powderCount", None)
    p["extra"].pop("powderSeconds", None)
    if p["extra"]["material"] == "print3d" and not p["extra"].get("printReadyAt"):
        p["extra"]["printReadyAt"] = now + CATALOG["materials"]["print3d"]["printSeconds"] * 1000
        conn.execute(update(players).where(players.c.uid == uid).values(
            state_json=_json(p["extra"]), updated_ms=now,
        ))
    before_fingers = tuple(p["extra"].get(key) for key in ("fingerCount", "fingerLimit", "fingerDate", "bruiseUntil"))
    _refresh_fingers(p["extra"], now)
    if (before_powder != p["extra"]["powderDurability"]
            or before_fingers != tuple(p["extra"].get(key)
                                       for key in ("fingerCount", "fingerLimit", "fingerDate", "bruiseUntil"))):
        conn.execute(update(players).where(players.c.uid == uid).values(
            state_json=_json(p["extra"]), updated_ms=now,
        ))
    for kind, item_id in (("material", "print3d"), ("bearing", "sleeve"), ("hand", "hand")):
        where = (inventory.c.uid == uid) & (inventory.c.type == kind) & (inventory.c.item_id == item_id)
        if conn.execute(select(inventory.c.uid).where(where)).first() is None:
            conn.execute(insert(inventory).values(
                uid=uid, type=kind, item_id=item_id,
                state_json=_json(_item_default(kind)), updated_ms=now,
            ))
    return p


def _items(conn, uid):
    stmt = select(inventory).where(inventory.c.uid == uid).order_by(inventory.c.type, inventory.c.item_id)
    if conn.dialect.name != "sqlite":
        stmt = stmt.with_for_update()
    return {(r["type"], r["item_id"]): json.loads(r["state_json"])
            for r in conn.execute(stmt).mappings()}


def _save_player(conn, p, now):
    values = {key: p[key] for key in (
        "balance_milli", "income_milli", "income_carry", "total_turns", "reverse_turns",
        "best_rpm", "best_airflow", "revision",
    )}
    conn.execute(update(players).where(players.c.uid == p["uid"]).values(
        **values, state_json=_json(p["extra"]), updated_ms=now,
    ))


def _save_items(conn, uid, items, now):
    for (kind, item_id), state in sorted(items.items()):
        where = (inventory.c.uid == uid) & (inventory.c.type == kind) & (inventory.c.item_id == item_id)
        if conn.execute(select(inventory.c.uid).where(where)).first():
            conn.execute(update(inventory).where(where).values(state_json=_json(state), updated_ms=now))
        else:
            conn.execute(insert(inventory).values(
                uid=uid, type=kind, item_id=item_id, state_json=_json(state), updated_ms=now,
            ))


def _recover(p, now, observed_ms=0):
    x = p["extra"]
    idle = max(0, now - x["sweatRestAt"] - observed_ms)
    x["sweat"] = max(0, x["sweat"] - idle / 1000 / CATALOG["sweat"]["recoverSeconds"])
    x["sweatRestAt"] = now


def _refresh_fingers(x, now):
    """Fingers are a daily allowance that resets at Shanghai midnight."""
    today = _date(now)
    if x.get("fingerDate") != today or type(x.get("fingerCount")) is not int:
        x["fingerCount"] = _finger_count()
        x["fingerLimit"] = _finger_count()
        x["fingerDate"] = today
        x["bruiseUntil"] = 0
    elif type(x.get("fingerLimit")) is not int or x["fingerLimit"] < x["fingerCount"]:
        x["fingerLimit"] = max(_finger_count(), x["fingerCount"])
    if x.get("bruiseUntil", 0) <= now:
        x["bruiseUntil"] = 0


def _snapshot(conn, p, now, items=None):
    items = _items(conn, p["uid"]) if items is None else items
    x = dict(p["extra"])
    _refresh_fingers(x, now)
    live = conn.execute(select(play_sessions.c.session_id).where(
        (play_sessions.c.uid == p["uid"]) & (play_sessions.c.active == 1)
        & (play_sessions.c.last_report_ms >= now - IDLE_MS)
    )).first()
    if not live:
        x["sweat"] = max(0, x["sweat"] - max(0, now - x["sweatRestAt"])
                         / 1000 / CATALOG["sweat"]["recoverSeconds"])
        x["sweatRestAt"] = now
    day = conn.execute(select(daily_stats).where(
        (daily_stats.c.uid == p["uid"]) & (daily_stats.c.day == _date(now))
    )).mappings().first()
    campaign = dict(
        x, balance=p["balance_milli"] / 1000,
        nextFingerLimit=_finger_count(),
        totalAirflow=float((Decimal(p["income_milli"]) + Decimal(p["income_carry"])) / 1000),
        todayAirflow=float((Decimal(day["income_milli"]) + Decimal(day["income_carry"])) / 1000) if day else 0,
        todayMaxRpm=day["max_rpm"] if day else 0,
        bestRpm=p["best_rpm"], todayMaxAirflow=day["max_airflow"] if day else 0,
        bestAirflow=p["best_airflow"], date=_date(now),
        ownedMaterials=[id for kind, id in items if kind == "material"],
        ownedBearings=[id for kind, id in items if kind == "bearing"],
        ownedHands=[id for kind, id in items if kind == "hand"],
        bearingTurns={id: items.get(("bearing", id), {"turns": 0})["turns"] for id in CATALOG["bearings"]},
        bearingDamaged={id: items.get(("bearing", id), {}).get("damaged", False) for id in CATALOG["bearings"]},
        handDurability={id: items.get(("hand", id), {"durability": 100})["durability"]
                        for id in CATALOG["hands"] if id != "hand"},
        handContactSeconds={id: items.get(("hand", id), {"contact_seconds": 0})["contact_seconds"]
                            for id in CATALOG["hands"] if id != "hand"},
        brokenBlades=items[("material", x["material"])]["broken"],
        storedBrokenBlades={id: state["broken"] for (kind, id), state in items.items() if kind == "material"},
    )
    session.setdefault("fan_game_csrf", secrets.token_urlsafe(32))
    return dict(campaign=campaign, total_turns=p["total_turns"], revision=p["revision"],
                catalog=_catalog(), csrf_token=session["fan_game_csrf"], server_time_ms=now,
                server_records=request.fan_game_server_records,
                challenge_records=_challenge_records(conn, p["uid"], request.fan_game_site_host, now))


def _challenge_records(conn, uid, site_host, now, include_server_materials=True):
    local_day = datetime.fromtimestamp(now / 1000, SHANGHAI).date()
    midnight = datetime.combine(local_day, datetime.min.time(), SHANGHAI)
    today_ms = int(midnight.timestamp() * 1000)
    week_ms = int((midnight - timedelta(days=local_day.weekday())).timestamp() * 1000)
    aggregates = []
    for kind, aggregate in (("airflow", func.max), ("stop", func.min)):
        for label, personal, since in (
            ("personal_today", True, today_ms),
            ("personal_best", True, None),
            ("server_today", False, today_ms),
            ("server_week", False, week_ms),
        ):
            eligible = challenge_logs.c.challenge_type == kind
            if personal:
                eligible &= challenge_logs.c.uid == uid
            if since is not None:
                eligible &= challenge_logs.c.ended_ms >= since
            aggregates.append(aggregate(case((eligible, challenge_logs.c.score))).label(f"{kind}_{label}"))
    stmt = select(*aggregates).select_from(
        challenge_logs.join(players, challenge_logs.c.uid == players.c.uid)
    ).where(challenge_logs.c.status == "completed", challenge_logs.c.ended_ms <= now,
            players.c.site_host == site_host)
    if not include_server_materials:
        return dict(conn.execute(stmt).mappings().one())

    scores = stmt.subquery()
    columns = list(scores.c)
    for kind in ("airflow", "stop"):
        for label, since in (("server_today", today_ms), ("server_week", week_ms)):
            key = f"{kind}_{label}"
            material_key = f"{key}_material"
            material = (select(challenge_logs.c.material)
                .select_from(challenge_logs.join(players, challenge_logs.c.uid == players.c.uid))
                .where(challenge_logs.c.challenge_type == kind, challenge_logs.c.status == "completed",
                       challenge_logs.c.ended_ms >= since, challenge_logs.c.ended_ms <= now,
                       players.c.site_host == site_host, challenge_logs.c.score == scores.c[key])
                .order_by(challenge_logs.c.ended_ms, challenge_logs.c.challenge_id)
                .limit(1).correlate(scores).scalar_subquery())
            columns.append(material.label(material_key))
    return dict(conn.execute(select(*columns)).mappings().one())


def _challenge_new_records(conn, uid, site_host, now, kind, score):
    previous = _challenge_records(conn, uid, site_host, now, include_server_materials=False)
    return {
        label: previous[f"{kind}_{label}"] is None
        or (score > previous[f"{kind}_{label}"] if kind == "airflow"
            else score < previous[f"{kind}_{label}"])
        for label in ("personal_today", "personal_best", "server_today", "server_week")
    }


def _cached_server_records(site_host, now):
    day = _date(now)
    key = (site_host, day)
    with _records_lock:
        timestamp = time.monotonic()
        cached = _records_cache.get(key)
        if cached and 0 <= timestamp - cached[0] < RECORDS_CACHE_SECONDS:
            _records_cache.move_to_end(key)
            return cached[1]
        with _engine.connect() as conn:
            records = _server_records(conn, site_host, now)
        _records_cache[key] = (time.monotonic(), records)
        _records_cache.move_to_end(key)
        if len(_records_cache) > RECORDS_CACHE_CAPACITY:
            _records_cache.popitem(last=False)
        return records


def _server_records(conn, site_host, now):
    today = datetime.fromtimestamp(now / 1000, SHANGHAI).date()
    week_start = today - timedelta(days=today.weekday())
    totals = (
        select(daily_stats.c.uid,
               func.sum(daily_stats.c.turns).label("turns"),
               func.max(daily_stats.c.max_rpm).label("max_rpm"),
               func.max(daily_stats.c.max_airflow).label("max_airflow"))
        .select_from(daily_stats.join(players, daily_stats.c.uid == players.c.uid))
        .where(players.c.site_host == site_host,
               daily_stats.c.day >= week_start.isoformat(),
               daily_stats.c.day <= today.isoformat())
        .group_by(daily_stats.c.uid)
    ).subquery()
    weekly = conn.execute(select(func.max(totals.c.turns), func.max(totals.c.max_rpm),
                                 func.max(totals.c.max_airflow))).one()
    daily = conn.execute(
        select(func.max(daily_stats.c.turns), func.max(daily_stats.c.max_rpm), func.max(daily_stats.c.max_airflow))
        .select_from(daily_stats.join(players, daily_stats.c.uid == players.c.uid))
        .where(players.c.site_host == site_host, daily_stats.c.day == today.isoformat())
    ).one()
    return dict(today_turns=daily[0] or 0, today_rpm=daily[1] or 0, today_airflow=daily[2] or 0,
                week_turns=weekly[0] or 0, week_rpm=weekly[1] or 0, week_airflow=weekly[2] or 0)


def _key(payload):
    key = payload.get("idempotency_key")
    try:
        if not isinstance(key, str) or str(uuid.UUID(key)) != key:
            raise ValueError
    except (ValueError, AttributeError):
        raise GameError("INVALID_KEY", "Canonical UUID idempotency_key required")
    return key


def _valid_uuid(value):
    if not isinstance(value, str) or len(value) != 36:
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _report_session_id(payload):
    sid = payload.get("play_session_id")
    if not _valid_uuid(sid):
        raise GameError("INVALID_SESSION_ID", "Canonical UUID play_session_id required")
    return sid


def _integer(value, name, minimum=0, maximum=2147483647):
    if type(value) is not int or not minimum <= value <= maximum:
        raise GameError("INVALID_REPORT", f"{name} must be an integer in [{minimum}, {maximum}]")
    return value


def _number(value, name, maximum=None, signed=False):
    try:
        finite = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite:
        raise GameError("INVALID_REPORT", f"{name} must be finite")
    if (not signed and value < 0) or (maximum is not None and abs(value) > maximum):
        raise GameError("INVALID_REPORT", f"{name} out of bounds")
    return float(value)


def _response(result, status):
    if status == 200:
        return make_success_response(result)
    return make_error_response(result["code"], result["message"], status)


def _conflict_risk(conn, event_id, code):
    row = conn.execute(select(events.c.risk_json).where(events.c.event_id == event_id)).first()
    risks = json.loads(row[0])
    if code not in risks:
        risks.append(code)
        conn.execute(update(events).where(events.c.event_id == event_id).values(risk_json=_json(risks)))


@contextmanager
def _game_transaction(action, payload, site_host):
    with _engine.connect() as conn:
        lock_name = None
        if (conn.dialect.name == "mysql" and action == "challenge_finish"
                and isinstance(payload, dict) and payload.get("outcome") == "completed"):
            lock_name = "fan-record-" + hashlib.sha256(site_host.encode()).hexdigest()[:48]
            acquired = conn.execute(select(func.get_lock(lock_name, 10))).scalar()
            conn.commit()
            if acquired != 1:
                raise GameError("RECORDS_BUSY", "Challenge records are busy; retry settlement", 503)
        try:
            with conn.begin():
                yield conn
        finally:
            if lock_name:
                try:
                    released = conn.execute(select(func.release_lock(lock_name))).scalar()
                    conn.commit()
                    if released != 1:
                        raise RuntimeError("Challenge record lock was not held")
                except Exception:
                    conn.invalidate()
                    raise


def _execute(action):
    uid, payload = request.fan_game_uid, getattr(request, "fan_game_payload", None)
    try:
        key = _key(payload) if payload is not None else None
        canonical = _json(payload)
        fingerprint = hashlib.sha256((action + ":" + canonical).encode()).hexdigest()
        with _stripes[hash(uid) % len(_stripes)]:
            request.fan_game_server_records = _cached_server_records(request.fan_game_site_host, _now_ms())
            with _game_transaction(action, payload, request.fan_game_site_host) as conn:
                now = _now_ms()
                p = _player(conn, uid, now, request.fan_game_site_host,
                            request.fan_game_user_identifier)
                if payload is None:
                    return make_success_response(_snapshot(conn, p, now))
                prior = conn.execute(select(events).where(
                    (events.c.uid == uid) & (events.c.idempotency_key == key)
                )).mappings().first()
                if prior:
                    if prior["fingerprint"] != fingerprint:
                        _conflict_risk(conn, prior["event_id"], "IDEMPOTENCY_CONFLICT")
                        return make_error_response(
                            "IDEMPOTENCY_CONFLICT", "Key was used with a different payload", 409,
                        )
                    result = json.loads(prior["result_json"])
                    if prior["status_code"] == 200:
                        session.setdefault("fan_game_csrf", secrets.token_urlsafe(32))
                        result["csrf_token"] = session["fan_game_csrf"]
                    return _response(result, prior["status_code"])
                # A reused sequence never creates a second ledger event, even under another key.
                sid, seq = payload.get("play_session_id"), payload.get("seq")
                if action == "report" and _valid_uuid(sid) and type(seq) is int:
                    prior_seq = conn.execute(select(events.c.event_id).where(
                        (events.c.uid == uid) & (events.c.session_id == sid) & (events.c.seq == seq)
                    )).first()
                    if prior_seq:
                        _conflict_risk(conn, prior_seq[0], "SEQUENCE_CONFLICT")
                        return make_error_response(
                            "SEQUENCE_CONFLICT", "Sequence already recorded; replay original key", 409,
                        )
                before = p["balance_milli"]
                risk = []
                linked_sid, linked_seq = None, None
                # Rejections persist outside a savepoint; failed operations cannot partially mutate.
                try:
                    with conn.begin_nested():
                        if action == "start":
                            result, linked_sid = _start(conn, p, now, payload)
                        elif action == "report":
                            sid = _report_session_id(payload)
                            owned = conn.execute(select(play_sessions.c.session_id).where(
                                (play_sessions.c.uid == uid) & (play_sessions.c.session_id == sid)
                            )).first()
                            if owned:
                                linked_sid = sid
                                if type(seq) is int and 1 <= seq <= 2147483647:
                                    linked_seq = seq
                            result = _report(conn, p, payload, now, risk)
                        elif action in ("challenge_start", "challenge_ready", "challenge_finish"):
                            result = _challenge_action(conn, p, payload, now, action)
                        else:
                            result = _mutate(conn, p, payload, now)
                    status = 200
                except GameError as exc:
                    status = exc.status
                    result = {"code": exc.code, "message": exc.message}
                    risk.append(exc.code)
                    # A rejected observation has consumed its ledger sequence;
                    # restart rather than leave an ambiguous partially usable stream.
                    if action == "report" and linked_sid:
                        conn.execute(update(play_sessions).where(
                            play_sessions.c.session_id == linked_sid
                        ).values(active=0))
                        conn.execute(update(challenge_logs).where(
                            (challenge_logs.c.session_id == linked_sid) & (challenge_logs.c.status == "active")
                        ).values(status="abandoned", ended_ms=now, updated_ms=now))
                if status != 200:
                    balance = before
                else:
                    balance = p["balance_milli"]
                conn.execute(insert(events).values(
                    event_id=str(uuid.uuid4()), uid=uid, idempotency_key=key,
                    session_id=linked_sid, seq=linked_seq, action=action, fingerprint=fingerprint,
                    delta_milli=balance - before, balance_milli=balance,
                    status_code=status, result_json=_json(result), request_json=canonical,
                    risk_json=_json(risk), created_ms=now,
                ))
                return _response(result, status)
    except GameError as exc:
        return make_error_response(exc.code, exc.message, exc.status)
    except (SQLAlchemyError, RuntimeError, AttributeError):
        _logger.exception("fan-game database unavailable; verify manual V010/V011/V014/V015/V016/V017/V018 game schema")
        return make_error_response("FAN_GAME_UNAVAILABLE", "Database unavailable; verify game schema", 503)


def _start(conn, p, now, payload):
    if payload.get("physics_engine", "legacy") != physics_engine():
        raise GameError("PHYSICS_ENGINE_CHANGED", "物理引擎已变更，请刷新页面。", 409)
    # Player lock is already held; session locks always precede inventory locks.
    _lock_sessions(conn, p["uid"])
    _recover(p, now)
    conn.execute(update(challenge_logs).where(
        (challenge_logs.c.uid == p["uid"]) & (challenge_logs.c.status == "active")
    ).values(status="abandoned", ended_ms=now, updated_ms=now))
    conn.execute(update(play_sessions).where(play_sessions.c.uid == p["uid"]).values(active=0))
    items = _items(conn, p["uid"])
    sid = str(uuid.uuid4())
    baseline = {kind: p["extra"][kind] for kind in ("material", "bearing", "hand")}
    baseline["finger_date"] = p["extra"]["fingerDate"]
    baseline["finger_count"] = p["extra"]["fingerCount"]
    baseline["broken"] = items[("material", baseline["material"])]["broken"]
    baseline["observed_ms"] = 0
    conn.execute(insert(play_sessions).values(
        session_id=sid, uid=p["uid"], revision=p["revision"], catalog_version=_catalog()["version"],
        seq=0, active=1, started_ms=now, last_report_ms=now,
        reported_ms=0, credited_ms=0, state_json=_json(baseline),
    ))
    _save_player(conn, p, now)
    return dict(_snapshot(conn, p, now, items), play_session_id=sid, seq=0), sid


def _lock_sessions(conn, uid, sid=None):
    where = (play_sessions.c.uid == uid) & (
        (play_sessions.c.active == 1) | (play_sessions.c.session_id == sid)
    )
    stmt = select(play_sessions).where(where).order_by(play_sessions.c.session_id)
    if conn.dialect.name != "sqlite":
        stmt = stmt.with_for_update()
    return list(conn.execute(stmt).mappings())


def _active_challenge(conn, uid, now):
    row = conn.execute(select(challenge_logs).where(
        (challenge_logs.c.uid == uid) & (challenge_logs.c.status == "active")
    )).mappings().first()
    if row:
        play = conn.execute(select(play_sessions.c.active, play_sessions.c.last_report_ms).where(
            play_sessions.c.session_id == row["session_id"]
        )).mappings().first()
        if not play or not play["active"] or now - play["last_report_ms"] > IDLE_MS:
            conn.execute(update(challenge_logs).where(
                challenge_logs.c.challenge_id == row["challenge_id"]
            ).values(status="abandoned", ended_ms=now, updated_ms=now))
            return None
    return row


def _challenge_action(conn, p, payload, now, action):
    new_records = None
    stop_reward_milli = None
    sid = _report_session_id(payload)
    sessions = _lock_sessions(conn, p["uid"], sid)
    play = next((s for s in sessions if s["session_id"] == sid and s["active"]), None)
    if not play or now - play["last_report_ms"] > IDLE_MS:
        raise GameError("SESSION_INVALID", "Start a new play session", 409)
    if _integer(payload.get("revision"), "revision", maximum=9223372036854775807) != p["revision"]:
        raise GameError("REVISION_CONFLICT", "Equipment changed; restart session", 409)
    if play["catalog_version"] != _catalog()["version"]:
        raise GameError("CATALOG_CONFLICT", "Refresh the catalog and restart session", 409)
    current = _active_challenge(conn, p["uid"], now)
    if action == "challenge_start":
        if current:
            raise GameError("CHALLENGE_ACTIVE", "Finish the current challenge first", 409)
        kind = payload.get("kind")
        if kind not in ("airflow", "stop"):
            raise GameError("INVALID_CHALLENGE", "Unknown challenge type")
        broken = _items(conn, p["uid"])[("material", p["extra"]["material"])]["broken"]
        if kind == "stop" and broken:
            raise GameError("CHALLENGE_INVALID", "An intact fan is required", 409)
        cid = str(uuid.uuid4())
        conn.execute(insert(challenge_logs).values(
            challenge_id=cid, uid=p["uid"], session_id=sid, challenge_type=kind,
            material=p["extra"]["material"], bearing=p["extra"]["bearing"], hand=p["extra"]["hand"],
            powder_durability=p["extra"]["powderDurability"], status="active",
            started_ms=now, ready_ms=None,
            ended_ms=None, duration_ms=0, score=0, peak_rpm=0, peak_airflow=0,
            airflow_ft3=0, earned_milli=0, turns=0, last_rpm=None,
            broken_json=_json(broken), updated_ms=now,
        ))
    else:
        if not current or current["session_id"] != sid or payload.get("challenge_id") != current["challenge_id"]:
            raise GameError("CHALLENGE_INVALID", "No matching active challenge", 409)
        cid = current["challenge_id"]
        if action == "challenge_ready":
            if current["ready_ms"] is not None:
                raise GameError("CHALLENGE_INVALID", "Challenge cannot enter timing", 409)
            if current["challenge_type"] == "stop" and json.loads(current["broken_json"]):
                raise GameError("CHALLENGE_INVALID", "An intact fan is required", 409)
            preparation = _number(payload.get("preparation_observed_ms"), "preparation_observed_ms")
            state = json.loads(play["state_json"])
            earliest = max(0, current["started_ms"] - play["started_ms"] - MAX_OBSERVATION_DELAY_MS)
            if (preparation < math.floor(state["observed_ms"]) or preparation < earliest
                    or preparation > now - play["started_ms"]):
                raise GameError("INVALID_CHALLENGE", "Preparation timestamp is outside the observation interval", 409)
            state["challenge_preparation"] = {"challenge_id": cid, "observed_ms": preparation}
            conn.execute(update(play_sessions).where(play_sessions.c.session_id == sid).values(state_json=_json(state)))
            conn.execute(update(challenge_logs).where(challenge_logs.c.challenge_id == cid)
                         .values(ready_ms=-1, updated_ms=now))
        else:
            outcome = payload.get("outcome")
            if outcome not in ("completed", "failed", "abandoned"):
                raise GameError("INVALID_CHALLENGE", "Unknown challenge outcome")
            duration_ms = current["duration_ms"]
            session_state = json.loads(play["state_json"])
            penalty = session_state.get("challenge_penalty", {})
            if penalty.get("challenge_id") != cid:
                penalty = {}
            penalty_ms = penalty.get("total_ms", 0)
            stop_terminal = session_state.get("stop_terminal")
            if not stop_terminal or stop_terminal.get("challenge_id") != cid:
                stop_terminal = None
            if (current["challenge_type"] == "stop" and outcome == "completed" and stop_terminal
                    and payload.get("end_observed_ms") is None):
                raise GameError("INVALID_CHALLENGE", "Stopped observation requires its end timestamp")
            if current["ready_ms"] is not None and current["ready_ms"] >= 0:
                observed_end = play["started_ms"] + session_state["observed_ms"]
                if payload.get("end_observed_ms") is not None:
                    end_offset = _number(payload["end_observed_ms"], "end_observed_ms")
                    requested_end = play["started_ms"] + end_offset
                    if requested_end < current["ready_ms"] or requested_end > observed_end:
                        raise GameError("INVALID_CHALLENGE", "Challenge end timestamp is outside the observation interval")
                    if (current["challenge_type"] == "stop" and outcome == "completed" and stop_terminal
                            and abs(end_offset - stop_terminal["observed_ms"]) > 0.001):
                        raise GameError("INVALID_CHALLENGE", "Challenge end does not match the stopped observation")
                    observed_end = requested_end
                duration_ms = max(0, observed_end - current["ready_ms"])
                if current["challenge_type"] == "airflow":
                    duration_ms = min(30000, duration_ms)
            if outcome == "completed":
                broken = json.loads(current["broken_json"])
                if current["ready_ms"] is None or current["ready_ms"] < 0:
                    raise GameError("CHALLENGE_INVALID", "Challenge has not started", 409)
                if (current["challenge_type"] == "airflow"
                        and observed_end + .001 < penalty.get("deadline_ms", current["ready_ms"] + 30000)
                        and len(broken) < 7):
                    raise GameError("CHALLENGE_INVALID", "Airflow challenge is not finished", 409)
                stop_broken = stop_terminal["broken"] if stop_terminal else broken
                stop_rpm = stop_terminal["rpm"] if stop_terminal else current["last_rpm"]
                if current["challenge_type"] == "stop" and (stop_broken or duration_ms <= 0
                        or duration_ms + penalty_ms > CATALOG["motor"]["stopTimeoutSeconds"] * 1000
                        or penalty.get("expired", False)
                        or stop_terminal and stop_terminal.get("hold_required") and not stop_terminal.get("hold_complete")
                        or stop_rpm is None or abs(stop_rpm) > 1):
                    raise GameError("CHALLENGE_INVALID", "Stop challenge did not succeed", 409)
            score = (duration_ms + penalty_ms) / 1000 if current["challenge_type"] == "stop" else current["airflow_ft3"]
            if outcome == "completed":
                new_records = _challenge_new_records(
                    conn, p["uid"], request.fan_game_site_host, now, current["challenge_type"], score)
                if current["challenge_type"] == "stop":
                    rewards = CATALOG["stopRewards"]
                    amount = next((tier["amount"] for tier in rewards["tiers"]
                                   if score <= tier["maxSeconds"]), rewards["completion"])
                    stop_reward_milli = amount * 1000
                    if p["balance_milli"] + stop_reward_milli > 9223372036854775807:
                        raise GameError("WALLET_OVERFLOW", "Wallet storage limit reached", 409)
                    p["balance_milli"] += stop_reward_milli
                    _save_player(conn, p, now)
            conn.execute(update(challenge_logs).where(challenge_logs.c.challenge_id == cid)
                         .values(status=outcome, score=score, duration_ms=duration_ms, ended_ms=now, updated_ms=now))
    result = _snapshot(conn, p, now)
    row = conn.execute(select(challenge_logs).where(challenge_logs.c.challenge_id == cid)).mappings().one()
    challenge = dict(row)
    challenge["kind"] = challenge.pop("challenge_type")
    if new_records is not None:
        result["challenge_new_records"] = new_records
    if stop_reward_milli is not None:
        result["stop_reward_milli"] = stop_reward_milli
    return dict(result, challenge=challenge)


def _validate_slices(payload):
    slices = payload.get("slices")
    if not isinstance(slices, list) or not 1 <= len(slices) <= 20:
        raise GameError("INVALID_REPORT", "Between 1 and 20 slices required")
    clean = []
    for raw in slices:
        if not isinstance(raw, dict):
            raise GameError("INVALID_REPORT", "Slice must be an object")
        s = {name: _number(raw.get(name), name) for name in (
            "duration_ms", "turns", "forward_turns", "peak_rpm", "peak_forward_rpm", "peak_airflow", "press_ms",
            "contact_ms", "effort_ms",
        )}
        s["gear_wear"] = _number(raw.get("gear_wear"), "gear_wear", 100)
        s["powder_wear"] = _number(raw.get("powder_wear"), "powder_wear", CATALOG["consumables"]["powder"]["maxDurability"])
        s["bearing_impact_turns"] = _number(raw.get("bearing_impact_turns"), "bearing_impact_turns", 1_000_000_000)
        s["bearing_turns"] = _number(raw.get("bearing_turns", s["turns"]), "bearing_turns")
        if "bearing_damaged" in raw and raw["bearing_damaged"] is not True:
            raise GameError("INVALID_REPORT", "bearing_damaged must be true")
        s["bearing_damaged"] = raw.get("bearing_damaged", False)
        s["end_rpm"] = _number(raw.get("end_rpm"), "end_rpm", MAX_RPM, signed=True)
        s["_has_actual_forward_turns"] = "actual_forward_turns" in raw
        s["actual_forward_turns"] = _number(
            raw.get("actual_forward_turns", s["forward_turns"]), "actual_forward_turns")
        d = s["duration_ms"]
        if not 0 < d <= 10000 or s["peak_rpm"] > MAX_RPM or abs(s["end_rpm"]) > s["peak_rpm"] + 1e-6:
            raise GameError("INVALID_REPORT", "Duration or RPM outside safety envelope")
        if s["peak_forward_rpm"] > s["peak_rpm"]:
            raise GameError("INVALID_REPORT", "Forward peak RPM exceeds absolute peak RPM")
        if (s["bearing_turns"] > MAX_RPM * d / 60000 + 1e-7
                or s["forward_turns"] > s["turns"] + 1e-7
                or s["forward_turns"] > min(s["peak_forward_rpm"], CATALOG["airflow"]["earningRpmCap"]) * d / 60000 + 1e-7
                or s["turns"] > s["peak_rpm"] * d / 60000 + 1e-7
                or s["actual_forward_turns"] + 1e-7 < s["forward_turns"]
                or s["actual_forward_turns"] > s["turns"] + 1e-7
                or s["actual_forward_turns"] > s["peak_forward_rpm"] * d / 60000 + 1e-7):
            raise GameError("INVALID_REPORT", "Revolutions exceed duration/RPM bounds")
        if (s["press_ms"] > d or s["contact_ms"] > d
                or s["effort_ms"] > s["press_ms"] + 1e-6
                or s["effort_ms"] < .6 * s["press_ms"] - 1e-6):
            raise GameError("INVALID_REPORT", "Contact or effort outside bounds")
        broken = raw.get("broken_blades")
        if (not isinstance(broken, list) or len(broken) > 7
                or any(type(i) is not int or not 0 <= i < 7 for i in broken)
                or len(set(broken)) != len(broken)):
            raise GameError("INVALID_REPORT", "Unique blade slots 0..6 required")
        s["broken_blades"] = sorted(broken)
        fingers = raw.get("finger_count")
        if fingers is not None and (type(fingers) is not int or not 0 <= fingers <= MAX_FINGER_COUNT):
            raise GameError("INVALID_REPORT", "finger_count must be a nonnegative safe integer")
        s["finger_count"] = fingers
        finger_date = raw.get("finger_date")
        if finger_date is not None:
            if not isinstance(finger_date, str):
                raise GameError("INVALID_REPORT", "finger_date must be an ISO date")
            try:
                if datetime.strptime(finger_date, "%Y-%m-%d").date().isoformat() != finger_date:
                    raise ValueError("Noncanonical date")
            except ValueError:
                raise GameError("INVALID_REPORT", "finger_date must be an ISO date")
        s["finger_date"] = finger_date
        s["bruise_until"] = (_number(raw.get("bruise_until"), "bruise_until")
                             if raw.get("bruise_until") is not None else None)
        injury_at = raw.get("challenge_injury_observed_ms")
        s["challenge_injury_observed_ms"] = (_number(injury_at, "challenge_injury_observed_ms")
                                              if injury_at is not None else None)
        for key in ("challenge_bruises", "challenge_cuts"):
            value = raw.get(key, 0)
            if type(value) is not int or not 0 <= value <= MAX_FINGER_COUNT:
                raise GameError("INVALID_REPORT", f"{key} must be a nonnegative integer")
            s[key] = value
        if (bool(s["challenge_bruises"] or s["challenge_cuts"]) !=
                (s["challenge_injury_observed_ms"] is not None)):
            raise GameError("INVALID_REPORT", "Challenge injury counts require an observation timestamp")
        s["stop_terminal_observed_ms"] = (
            _number(raw["stop_terminal_observed_ms"], "stop_terminal_observed_ms")
            if "stop_terminal_observed_ms" in raw else None)
        for flag in ("stop_hold_start", "stop_hold_failed"):
            if flag in raw and raw[flag] is not True:
                raise GameError("INVALID_REPORT", f"{flag} must be true")
            s[flag] = raw.get(flag, False)
        s["stop_hold_forward_degrees"] = (
            _number(raw["stop_hold_forward_degrees"], "stop_hold_forward_degrees")
            if "stop_hold_forward_degrees" in raw else None)
        s["stop_hold_complete_observed_ms"] = (
            _number(raw["stop_hold_complete_observed_ms"], "stop_hold_complete_observed_ms")
            if "stop_hold_complete_observed_ms" in raw else None)
        clean.append(s)
    if sum(s["duration_ms"] for s in clean) > 15000:
        raise GameError("INVALID_REPORT", "Maximum report duration is 15 seconds")
    return clean


def _broken_factor(broken):
    magnitude = math.hypot(sum(math.cos(i * math.tau / 7) for i in broken),
                           sum(math.sin(i * math.tau / 7) for i in broken))
    airflow = CATALOG["airflow"]
    return ((7 - len(broken)) / 7) ** airflow["missingBladeExponent"] * (
        1 - airflow["imbalancePenalty"] * magnitude / 7
    )


def _daily_add(conn, uid, start, duration, income, turns, rpm, peak_airflow, now):
    """Prorate a chronological slice at Shanghai midnight, never client dates."""
    end = start + duration
    cursor = start
    remaining_income = income
    remaining_turns = turns
    while cursor < end:
        local = datetime.fromtimestamp(cursor / 1000, SHANGHAI)
        midnight = datetime.combine(local.date() + timedelta(days=1), datetime.min.time(), SHANGHAI)
        boundary = min(end, midnight.timestamp() * 1000)
        fraction = Decimal(str(boundary - cursor)) / Decimal(str(duration))
        part_income = remaining_income if boundary == end else income * fraction
        part_turns = remaining_turns if boundary == end else turns * float(fraction)
        remaining_income -= part_income
        remaining_turns -= part_turns
        day = local.date().isoformat()
        where = (daily_stats.c.uid == uid) & (daily_stats.c.day == day)
        row = conn.execute(select(daily_stats).where(where)).mappings().first()
        amount = (Decimal(row["income_milli"]) + Decimal(row["income_carry"]) if row else Decimal(0))
        amount += part_income
        whole = int(amount.to_integral_value(rounding=ROUND_FLOOR))
        values = dict(income_milli=whole, income_carry=str(amount - whole),
                      turns=(row["turns"] if row else 0) + part_turns,
                      max_rpm=max(row["max_rpm"] if row else 0, rpm),
                      max_airflow=max(row["max_airflow"] if row else 0, peak_airflow), updated_ms=now)
        if row:
            conn.execute(update(daily_stats).where(where).values(**values))
        else:
            conn.execute(insert(daily_stats).values(uid=uid, day=day, **values))
        cursor = boundary


def _daily_fingers_add(conn, uid, day, used, now):
    where = (daily_stats.c.uid == uid) & (daily_stats.c.day == day)
    row = conn.execute(select(daily_stats.c.fingers_used).where(where)).first()
    if row:
        conn.execute(update(daily_stats).where(where).values(
            fingers_used=row.fingers_used + used, updated_ms=now))
    else:
        conn.execute(insert(daily_stats).values(
            uid=uid, day=day, income_milli=0, income_carry="0", turns=0,
            max_rpm=0, max_airflow=0, fingers_used=used, updated_ms=now))


def _report(conn, p, payload, now, risk):
    sid = _report_session_id(payload)
    sessions = _lock_sessions(conn, p["uid"], sid)
    play = next((dict(s) for s in sessions if s["session_id"] == sid), None)
    if not play or not play["active"]:
        raise GameError("SESSION_INVALID", "Start a new play session", 409)
    seq = _integer(payload.get("seq"), "seq", 1)
    if seq != play["seq"] + 1:
        raise GameError("SEQUENCE_CONFLICT", "Reports must be sequential", 409)
    revision = _integer(payload.get("revision"), "revision", maximum=9223372036854775807)
    if revision != p["revision"] or revision != play["revision"]:
        raise GameError("REVISION_CONFLICT", "Equipment changed; restart session", 409)
    version = _catalog()["version"]
    if payload.get("catalog_version") != version or play["catalog_version"] != version:
        raise GameError("CATALOG_CONFLICT", "Refresh the catalog and restart session", 409)
    if now - play["last_report_ms"] > IDLE_MS or now < play["started_ms"]:
        raise GameError("SESSION_EXPIRED", "Session idle limit is 60 seconds", 409)
    slices = _validate_slices(payload)
    duration = sum(s["duration_ms"] for s in slices)
    elapsed = now - play["started_ms"]
    observed_ms = _number(payload.get("observed_ms"), "observed_ms")
    if observed_ms > elapsed * 1.1 + 1:
        raise GameError("TIME_INFLATION", "Observation timestamp exceeds server elapsed time")
    if elapsed - observed_ms > MAX_OBSERVATION_DELAY_MS:
        raise GameError("OBSERVATION_STALE", "Observation timestamp is too far behind server time", 409)
    if play["reported_ms"] + duration > elapsed * 1.1 + 1:
        raise GameError("TIME_INFLATION", "Reported duration exceeds server elapsed time")
    if play["reported_ms"] + duration > elapsed:
        risk.append("ELAPSED_TOLERANCE")
    items = _items(conn, p["uid"])
    x = p["extra"]
    baseline = json.loads(play["state_json"])
    challenge_row = _active_challenge(conn, p["uid"], now)
    challenge = dict(challenge_row) if challenge_row and challenge_row["session_id"] == sid else None
    isolated = challenge is not None and challenge["challenge_type"] == "stop"
    material = x["material"]
    bearing = x["bearing"]
    if observed_ms < baseline["observed_ms"]:
        raise GameError("INVALID_REPORT", "Observation timestamps must be sequential")
    observed_ms = min(observed_ms, elapsed)
    if challenge and challenge["ready_ms"] == -1:
        anchor = payload.get("challenge_start_observed_ms")
        if anchor is not None:
            anchor = _number(anchor, "challenge_start_observed_ms")
            if anchor < math.floor(baseline["observed_ms"]) or anchor > observed_ms:
                raise GameError("INVALID_CHALLENGE", "Challenge start timestamp is outside the observation interval")
            preparation = baseline.get("challenge_preparation")
            if (not preparation or preparation.get("challenge_id") != challenge["challenge_id"]
                    or anchor < preparation["observed_ms"] + 3000):
                raise GameError("INVALID_CHALLENGE", "Preparation is not finished", 409)
            challenge["ready_ms"] = play["started_ms"] + anchor
    penalty = baseline.get("challenge_penalty")
    if challenge and (not penalty or penalty.get("challenge_id") != challenge["challenge_id"]):
        penalty = {"challenge_id": challenge["challenge_id"], "total_ms": 0}
        baseline["challenge_penalty"] = penalty
    last_injury_observed_ms = penalty.get("last_injury_observed_ms", 0) if penalty else 0
    for s in slices:
        terminal_at = s["stop_terminal_observed_ms"]
        terminal = baseline.get("stop_terminal")
        s["_stop_holding"] = bool(isolated and terminal
                                  and terminal.get("challenge_id") == challenge["challenge_id"]
                                  and terminal.get("hold_required"))
        if terminal_at is not None:
            if (not isolated or challenge["ready_ms"] is None or challenge["ready_ms"] < 0
                    or play["started_ms"] + terminal_at < challenge["ready_ms"] or terminal_at > observed_ms
                    or abs(s["end_rpm"]) > 1 or s["broken_blades"]
                    or terminal and terminal.get("challenge_id") == challenge["challenge_id"]):
                raise GameError("INVALID_CHALLENGE", "Invalid stopped observation", 409)
            terminal = {
                "challenge_id": challenge["challenge_id"], "observed_ms": terminal_at,
                "rpm": s["end_rpm"], "broken": s["broken_blades"],
                "hold_required": s["stop_hold_start"], "hold_complete": False, "hold_degrees": 0,
            }
            baseline["stop_terminal"] = terminal
        elif s["stop_hold_start"]:
            raise GameError("INVALID_CHALLENGE", "Hold requires a stopped observation", 409)
        hold_degrees = s["stop_hold_forward_degrees"]
        complete_at = s["stop_hold_complete_observed_ms"]
        if hold_degrees is not None or s["stop_hold_failed"] or complete_at is not None:
            if (not isolated or not terminal or terminal["challenge_id"] != challenge["challenge_id"]
                    or not terminal.get("hold_required") or terminal.get("hold_complete")
                    or terminal_at is not None or hold_degrees is None):
                raise GameError("INVALID_CHALLENGE", "Invalid stop hold observation", 409)
            terminal["hold_degrees"] += hold_degrees
            if s["stop_hold_failed"]:
                if complete_at is not None or terminal["hold_degrees"] < 1:
                    raise GameError("INVALID_CHALLENGE", "Invalid stop hold failure", 409)
                del baseline["stop_terminal"]
            elif complete_at is not None:
                if (terminal["hold_degrees"] >= 1 or s["broken_blades"]
                        or complete_at < terminal["observed_ms"] + 2000 - .001
                        or complete_at > observed_ms):
                    raise GameError("INVALID_CHALLENGE", "Invalid stop hold completion", 409)
                terminal["hold_complete"] = True
    if any(baseline[k] != x[k] for k in ("material", "bearing", "hand")):
        raise GameError("REVISION_CONFLICT", "Loadout changed", 409)
    broken = set(items[("material", material)]["broken"])
    for s in slices:
        if not broken.issubset(s["broken_blades"]):
            raise GameError("DAMAGE_HEALING", "Reports cannot restore broken blades")
        airflow_limit = (s["peak_forward_rpm"] / CATALOG["airflow"]["referenceRpm"]
                         * CATALOG["airflow"]["referenceCfm"]
                         * CATALOG["materials"][material]["airflow"]
                         * _broken_factor(broken))
        if s["peak_airflow"] > airflow_limit + 1e-6:
            raise GameError("INVALID_REPORT", "Peak airflow exceeds RPM and blade condition bounds")
        broken = set(s["broken_blades"])
    _recover(p, now, duration)
    # Each sent report advances the observation cursor, discarding unobserved gaps.
    budget = min(duration, max(0, observed_ms - baseline["observed_ms"]),
                 max(0, elapsed - play["credited_ms"]))
    baseline["observed_ms"] = observed_ms
    time_ratio = budget / duration
    observed_cursor = play["started_ms"] + observed_ms - budget
    amount = Decimal(0)
    new_turns = 0
    new_reverse_turns = 0
    challenge_amount = 0.0
    challenge_duration = 0.0
    _refresh_fingers(x, now)
    today = _date(now)
    for index, s in enumerate(slices):
        d = s["duration_ms"]
        credited = budget if index == len(slices) - 1 else min(d * time_ratio, budget)
        budget -= credited
        play["credited_ms"] += credited
        # Prorating removes tolerance income; no money can be minted for future time.
        ratio = Decimal(str(credited)) / Decimal(str(d))
        airflow = (Decimal(str(s["forward_turns"])) * ratio
                   * Decimal(str(CATALOG["airflow"]["referenceCfm"]))
                   / Decimal(str(CATALOG["airflow"]["referenceRpm"]))
                   * Decimal(str(CATALOG["materials"][material]["airflow"]))
                   * Decimal(str(_broken_factor(s["broken_blades"]))) * 1000)
        bearing_state = items[("bearing", bearing)]
        bearing_state["turns"] += s["bearing_turns"] + s["bearing_impact_turns"]
        if s["bearing_damaged"]:
            bearing_state["damaged"] = True
            bearing_state["turns"] = max(bearing_state["turns"], CATALOG["bearings"][bearing]["lifeTurns"])
        if not isolated:
            amount += airflow
            new_turns += s["turns"]
            if s["_has_actual_forward_turns"]:
                new_reverse_turns += max(0, s["turns"] - s["actual_forward_turns"])
        if challenge and credited:
            end = observed_cursor + credited
            ready = challenge["ready_ms"]
            cutoff = (penalty.get("deadline_ms", ready + 30000)
                      if ready is not None and ready >= 0 and challenge["challenge_type"] == "airflow" else end)
            eligible_ms = max(0, min(end, cutoff) - max(observed_cursor, ready)) if ready is not None and ready >= 0 else 0
            challenge_duration += eligible_ms
            challenge_amount += (s["actual_forward_turns"] * float(ratio)
                                 * (eligible_ms / credited)
                                 * CATALOG["airflow"]["referenceCfm"] / CATALOG["airflow"]["referenceRpm"]
                                 * CATALOG["materials"][material]["airflow"] * _broken_factor(s["broken_blades"]))
            challenge["peak_rpm"] = max(challenge["peak_rpm"], s["peak_forward_rpm"])
            challenge["peak_airflow"] = max(challenge["peak_airflow"], s["peak_airflow"])
            challenge["turns"] += s["turns"] * float(ratio)
            challenge["last_rpm"] = s["end_rpm"]
        injury_at = s["challenge_injury_observed_ms"]
        if injury_at is not None:
            if (not challenge or challenge["ready_ms"] is None or challenge["ready_ms"] < 0
                    or injury_at < last_injury_observed_ms - .001 or injury_at > observed_ms
                    or play["started_ms"] + injury_at < challenge["ready_ms"]):
                raise GameError("INVALID_CHALLENGE", "Invalid challenge injury observation", 409)
            last_injury_observed_ms = injury_at
            penalty["last_injury_observed_ms"] = injury_at
            injury_time = play["started_ms"] + injury_at
            limit = (30000 if challenge["challenge_type"] == "airflow"
                     else CATALOG["motor"]["stopTimeoutSeconds"] * 1000)
            deadline = penalty.get("deadline_ms", challenge["ready_ms"] + limit)
            holding = challenge["challenge_type"] == "stop" and s["_stop_holding"]
            if injury_time > deadline + .001 and not holding:
                raise GameError("INVALID_CHALLENGE", "Injury occurred after the challenge deadline", 409)
            added = 1000 * (s["challenge_bruises"] * CATALOG["challengePenalty"]["bruiseSeconds"]
                            + s["challenge_cuts"] * CATALOG["challengePenalty"]["cutSeconds"])
            penalty["total_ms"] += added
            if added > 0:
                penalty["deadline_ms"] = max(injury_time, deadline - added)
                if injury_time >= penalty["deadline_ms"]:
                    penalty["expired"] = True
        if x["hand"] != "hand":
            gear = items[("hand", x["hand"])]
            contact = s["contact_ms"] / 1000
            gear["contact_seconds"] += contact
            gear["durability"] = max(0, gear["durability"] - s["gear_wear"])
        x["sweat"] = min(1, max(
            0, x["sweat"] + s["effort_ms"] / 1000 / CATALOG["sweat"]["fullPressSeconds"]
            - (d - s["press_ms"]) / 1000 / CATALOG["sweat"]["recoverSeconds"],
        ))
        x["powderDurability"] = max(0, x["powderDurability"] - s["powder_wear"])
        if credited:
            if not isolated:
                _daily_add(conn, p["uid"], observed_cursor, credited, airflow, s["turns"],
                           s["peak_forward_rpm"], s["peak_airflow"], now)
            slice_end_date = _date(observed_cursor + credited - min(credited / 2, 0.001))
            slice_start_date = _date(observed_cursor)
            finger_date = s["finger_date"] or slice_start_date
            if (s["finger_count"] is not None and finger_date == slice_end_date
                    and (s["finger_date"] is not None or slice_start_date == slice_end_date)):
                if baseline.get("finger_date") != finger_date:
                    baseline["finger_date"] = finger_date
                    baseline["finger_count"] = x["fingerCount"] if finger_date == today else None
                previous = baseline.get("finger_count")
                if previous is not None:
                    remaining = min(previous, s["finger_count"])
                    if remaining < previous:
                        _daily_fingers_add(conn, p["uid"], finger_date, previous - remaining, now)
                    baseline["finger_count"] = remaining
            eligible = (s["finger_date"] == today or
                        s["finger_date"] is None and slice_start_date == today)
            if slice_end_date == today and eligible:
                if s["finger_count"] is not None:
                    x["fingerCount"] = min(x["fingerCount"], s["finger_count"])
                if s["bruise_until"] is not None:
                    x["bruiseUntil"] = min(s["bruise_until"], now + BRUISE_MS) if s["bruise_until"] > now else 0
        observed_cursor += credited
    items[("material", material)]["broken"] = sorted(broken)
    carry = Decimal(p["income_carry"]) + amount
    earned = int(carry.to_integral_value(rounding=ROUND_FLOOR))
    if p["balance_milli"] + earned > 9223372036854775807:
        raise GameError("WALLET_OVERFLOW", "Wallet storage limit reached", 409)
    p["balance_milli"] += earned
    p["income_milli"] += earned
    p["income_carry"] = str(carry - earned)
    p["total_turns"] += new_turns
    p["reverse_turns"] += new_reverse_turns
    if not isolated:
        p["best_rpm"] = max(p["best_rpm"], *(s["peak_forward_rpm"] for s in slices))
        p["best_airflow"] = max(p["best_airflow"], *(s["peak_airflow"] for s in slices))
    if challenge:
        conn.execute(update(challenge_logs).where(challenge_logs.c.challenge_id == challenge["challenge_id"]).values(
            duration_ms=challenge["duration_ms"] + challenge_duration,
            ready_ms=challenge["ready_ms"],
            airflow_ft3=challenge["airflow_ft3"] + challenge_amount,
            earned_milli=challenge["earned_milli"] + (earned if not isolated else 0),
            peak_rpm=challenge["peak_rpm"], peak_airflow=challenge["peak_airflow"],
            turns=challenge["turns"], last_rpm=challenge["last_rpm"],
            broken_json=_json(sorted(broken)), updated_ms=now,
        ))
    conn.execute(update(play_sessions).where(play_sessions.c.session_id == sid).values(
        seq=seq, reported_ms=play["reported_ms"] + duration,
        credited_ms=play["credited_ms"], last_report_ms=now, state_json=_json(baseline),
    ))
    _save_items(conn, p["uid"], items, now)
    _save_player(conn, p, now)
    return dict(_snapshot(conn, p, now, items), play_session_id=sid, seq=seq,
                earned_milli=earned, verdict="accepted")


def _mutate(conn, p, payload, now):
    action, item_id = payload.get("action"), payload.get("id")
    if not isinstance(action, str):
        raise GameError("INVALID_ACTION", "action must be a string")
    if "id" in payload and not isinstance(item_id, str):
        raise GameError("INVALID_ITEM", "id must be a string when provided")
    revision = _integer(payload.get("revision"), "revision", maximum=9223372036854775807)
    if revision != p["revision"]:
        raise GameError("REVISION_CONFLICT", "Refresh state before changing equipment", 409)
    _lock_sessions(conn, p["uid"])
    if _active_challenge(conn, p["uid"], now):
        raise GameError("CHALLENGE_ACTIVE", "Equipment is locked during a challenge", 409)
    items = _items(conn, p["uid"])
    x = p["extra"]
    cost = 0
    groups = {"Material": ("material", "materials"), "Bearing": ("bearing", "bearings"), "Hand": ("hand", "hands")}
    if isinstance(action, str) and action in {
        "buyMaterial", "equipMaterial", "buyBearing", "equipBearing", "buyHand", "equipHand",
    }:
        match = next((suffix for suffix in groups if action in ("buy" + suffix, "equip" + suffix)), None)
        if not match:
            raise GameError("INVALID_ACTION", "Unknown equipment action")
        kind, group = groups[match]
        if not isinstance(item_id, str) or item_id not in CATALOG[group]:
            raise GameError("INVALID_ITEM", "Unknown catalog item")
        owned = (kind, item_id) in items
        if action.startswith("equip") and not owned:
            raise GameError("NOT_OWNED", "Purchase equipment before equipping", 409)
        if action == "buyMaterial" and item_id == "print3d":
            raise GameError("PRINT_REQUIRED", "Install an automatically printed impeller")
        if action.startswith("buy") and (not owned or kind == "material"):
            priced_item = _catalog()[group][item_id]
            cost = priced_item["replaceCost"] if kind == "material" and owned else priced_item["price"]
            items[(kind, item_id)] = _item_default(kind)
        x[kind] = item_id
        if kind == "material" and item_id == "print3d" and not x["printReadyAt"]:
            x["printReadyAt"] = now + CATALOG["materials"]["print3d"]["printSeconds"] * 1000
    elif action == "serviceBearing":
        item = CATALOG["bearings"][x["bearing"]]
        bearing_state = items[("bearing", x["bearing"])]
        damaged = bearing_state.get("damaged", False)
        priced = _catalog()["bearings"][x["bearing"]]
        cost = priced["damageReplaceCost"] if damaged and x["bearing"] == "sleeve" else priced["service"]["cost"]
        bearing_state["turns"] = 0 if damaged else bearing_state["turns"] * item["service"]["keepWearFraction"] ** (1 / item["wearP"])
        bearing_state["damaged"] = False
    elif action == "replaceHand":
        item_id = item_id or x["hand"]
        if not isinstance(item_id, str) or ("hand", item_id) not in items or item_id == "hand":
            raise GameError("NOT_OWNED", "Owned hand equipment required")
        cost = _catalog()["hands"][item_id]["replaceCost"]
        items[("hand", item_id)] = _item_default("hand")
    elif action == "buyPowder":
        if x["powderDurability"] >= CATALOG["consumables"]["powder"]["maxDurability"]:
            raise GameError("POWDER_FULL", "Powder durability is already full", 409)
        cost = _catalog()["consumables"]["powder"]["price"]
        x["powderDurability"] = CATALOG["consumables"]["powder"]["maxDurability"]
        x["sweat"] = 0
    elif action == "installPrint":
        if not x["printReadyAt"] or now < x["printReadyAt"]:
            raise GameError("PRINT_NOT_READY", "Server print deadline has not been reached", 409)
        x["printReadyAt"] = now + CATALOG["materials"]["print3d"]["printSeconds"] * 1000
        x["material"] = "print3d"
        items[("material", "print3d")] = _item_default("material")
    else:
        raise GameError("INVALID_ACTION", "Unknown workshop action")
    price = int(Decimal(str(cost)) * 1000)
    if p["balance_milli"] < price:
        raise GameError("INSUFFICIENT_FUNDS", "Not enough fan coins", 409)
    p["balance_milli"] -= price
    p["revision"] += 1
    _recover(p, now)
    conn.execute(update(play_sessions).where(play_sessions.c.uid == p["uid"]).values(active=0))
    _save_items(conn, p["uid"], items, now)
    _save_player(conn, p, now)
    return _snapshot(conn, p, now, items)


@bp.get("/api/fan-game/state")
@bp.get("/api/fan-game/catalog")
def state():
    return _execute("state")


@bp.post("/api/fan-game/session/start")
def start():
    return _execute("start")


@bp.post("/api/fan-game/session/report")
def report():
    return _execute("report")


@bp.post("/api/fan-game/challenge/start")
def challenge_start():
    return _execute("challenge_start")


@bp.post("/api/fan-game/challenge/ready")
def challenge_ready():
    return _execute("challenge_ready")


@bp.post("/api/fan-game/challenge/finish")
def challenge_finish():
    return _execute("challenge_finish")


@bp.post("/api/fan-game/purchase")
@bp.post("/api/fan-game/service")
def workshop():
    return _execute("workshop")


@bp.get("/api/fan-game/debug-log-config")
def debug_log_config():
    enabled = bool(current_app.config.get("FAN_GAME_DEBUG_LOG_UPLOAD", False))
    if enabled:
        session.setdefault("fan_game_csrf", secrets.token_urlsafe(32))
    response = make_success_response({
        "enabled": enabled, "csrf_token": session.get("fan_game_csrf") if enabled else None,
    })
    response.headers["Cache-Control"] = "no-store"
    return response


@bp.post("/api/fan-game/debug-logs")
def upload_debug_log():
    payload = request.fan_game_payload
    log = payload.get("log")
    source = payload.get("source")
    if (source not in ("demo", "production") or not isinstance(log, dict)
            or log.get("format") != "fancool-fan-v2-debug" or type(log.get("version")) is not int
            or log["version"] != 1 or not isinstance(log.get("failure"), dict)
            or not isinstance(log["failure"].get("message"), str)
            or not log["failure"]["message"].strip()):
        return make_error_response("INVALID_DEBUG_LOG", "A frozen V2 pause log is required", 400)
    if not _debug_log_limiter.allow(
        [("uid:" + request.fan_game_uid, 3), ("ip:" + (request.remote_addr or "unknown"), 30)],
        time.monotonic(),
    ):
        return make_error_response("RATE_LIMITED", "Pause log upload limit reached; try later", 429)
    try:
        text = json.dumps(log, ensure_ascii=False, allow_nan=False)
    except (ValueError, TypeError):
        return make_error_response("INVALID_DEBUG_LOG", "Debug log must contain valid JSON values", 400)
    log_id = str(uuid.uuid4())
    try:
        with _engine.begin() as conn:
            conn.execute(insert(debug_logs).values(
                log_id=log_id, uid=request.fan_game_uid, site_host=request.fan_game_site_host,
                source=source, user_agent=request.headers.get("User-Agent", "")[:1024],
                message=log["failure"]["message"][:512], log_json=text, created_ms=_now_ms(),
            ))
    except SQLAlchemyError:
        _logger.exception("fan-game debug log upload failed; verify manual V013 schema")
        return make_error_response("DEBUG_LOG_UNAVAILABLE", "Debug log database unavailable; verify V013 schema", 503)
    return make_success_response({"log_id": log_id})


@bp.get("/api/fan-game/debug-logs/export")
def export_debug_logs():
    if _debug_access_checker is None or not _debug_access_checker(request.fan_game_user_identifier):
        return make_error_response("FORBIDDEN", "App access whitelist required to export debug logs", 403)
    try:
        with _engine.connect() as conn:
            rows = conn.execute(select(debug_logs).where(
                debug_logs.c.site_host == request.fan_game_site_host,
            ).order_by(debug_logs.c.created_ms.desc(), debug_logs.c.log_id).limit(20)).mappings().all()
    except SQLAlchemyError:
        _logger.exception("fan-game debug log export failed; verify manual V013 schema")
        return make_error_response("DEBUG_LOG_UNAVAILABLE", "Debug log database unavailable; verify V013 schema", 503)
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as output:
        for row in rows:
            output.writestr(f"{row['created_ms']}-{row['log_id']}.json", row["log_json"])
    archive.seek(0)
    response = send_file(archive, mimetype="application/zip", as_attachment=True,
                         download_name="fan-game-pause-logs.zip")
    response.headers["Cache-Control"] = "no-store"
    return response
