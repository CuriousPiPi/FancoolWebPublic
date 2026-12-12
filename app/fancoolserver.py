import os
import sys

if __name__ == '__main__':
    _entry_repo_root = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
    sys.path.insert(0, _entry_repo_root)
    _loaded_app = sys.modules.get('app')
    if _loaded_app is not None:
        _expected_app_dir = os.path.normcase(os.path.join(_entry_repo_root, 'app'))
        _loaded_app_dirs = {
            os.path.normcase(os.path.realpath(path))
            for path in getattr(_loaded_app, '__path__', [])
        }
        if _loaded_app_dirs != {_expected_app_dir}:
            raise RuntimeError(
                "Another checkout's 'app' package is already imported in this Python process. "
                "Restart the Jupyter kernel, then run this script again before importing app. "
                f"Expected package directory: {_expected_app_dir}; "
                f"loaded package directories: {sorted(_loaded_app_dirs)}"
            )

import logging
import time
import threading
import math
import signal
import json
import hashlib
import hmac
import tempfile
import requests  # Added for HTTP client
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Tuple, Any

from flask import Flask, request, render_template, session, jsonify, make_response, send_from_directory, abort, g, url_for
from sqlalchemy import create_engine, text
from sqlalchemy import exc as sa_exc
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash

from app.curves import pchip_cache
from app.curves.pchip_cache import eval_pchip
from app.curves import perf_model_service
from app.curves.lock_utils import startup_lock
from app import condition_meta_cache, model_meta_cache
from app.condition_sources import fetch_enabled_fallbacks, select_sources
from app import cache_event_bus, cache_event_handlers
from app.whistle_levels import load_whistle_levels, load_whistle_low_tonality_threshold, classify_whistle
from app.audio_services import spectrum_cache
from app.audio_services import spectrum_reader
from app.audio_services import audio_player
from app.audio_services.whistle_audio import generate_whistle_audio, WhistleAudioUnavailable
from app.common_utils import (
    sign_uid, unsign_uid, make_success_response, make_error_response,
    db_fetch_all, db_exec_write
)
from app.asset_manifest import ManifestLoader, create_asset_url_helper
from app.announcement_time import announcement_now, build_announcement_state
from app import access_control

from app import purchase_links, scoring_system, user_activity, file_share, fan_game

SCORE_CONDITION_IDS = scoring_system.SCORE_CONDITION_IDS
COMPOSITE_WEIGHTS = scoring_system.COMPOSITE_WEIGHTS
COMPOSITE_WEIGHT_ORDER = scoring_system.COMPOSITE_WEIGHT_ORDER
_cond_denom_cache = scoring_system._cond_denom_cache
_cond_denom_lock = scoring_system._cond_denom_lock
_RADAR_CIDS = scoring_system._RADAR_CIDS
CONDITION_FALLBACKS = scoring_system.CONDITION_FALLBACKS


def _parse_score_condition_pairs(raw_pairs) -> list[tuple[int, int]]:
    """Deduplicate requested model/condition pairs, allowing configured score conditions only."""
    uniq, seen = [], set()
    if not isinstance(raw_pairs, (list, tuple)):
        return uniq
    for pair in raw_pairs:
        try:
            model_id = int(pair.get('model_id'))
            condition_id = int(pair.get('condition_id'))
        except (AttributeError, TypeError, ValueError, OverflowError):
            continue
        key = (model_id, condition_id)
        if condition_id not in SCORE_CONDITION_IDS or key in seen:
            continue
        seen.add(key)
        uniq.append(key)
    return uniq
get_canonical_facts = scoring_system.get_canonical_facts
get_rankings_v2 = scoring_system.get_rankings_v2
get_recent_updates = scoring_system.get_recent_updates
refresh_visibility_scoring_caches = scoring_system.refresh_visibility_scoring_caches
_get_canonical_model_score = scoring_system._get_canonical_model_score
_sync_compute_and_cache = scoring_system._sync_compute_and_cache
_trigger_model_score_soft_refresh = scoring_system._trigger_model_score_soft_refresh
_get_ranked_lookup_with_fallback = scoring_system._get_ranked_lookup_with_fallback
_warmup_rankings_async = scoring_system._warmup_rankings_async
_build_condition_weights = scoring_system._build_condition_weights
register_rankings_warmup_hook = scoring_system.register_rankings_warmup_hook
BASELINE_VALID_LOWER_MIN_COUNT = scoring_system.BASELINE_VALID_LOWER_MIN_COUNT
BASELINE_VALID_LOWER_MIN_RATIO = scoring_system.BASELINE_VALID_LOWER_MIN_RATIO
BASELINE_VALID_UPPER_MIN_COUNT = scoring_system.BASELINE_VALID_UPPER_MIN_COUNT
BASELINE_VALID_UPPER_MIN_RATIO = scoring_system.BASELINE_VALID_UPPER_MIN_RATIO
BASELINE_DB_STEP = scoring_system.BASELINE_DB_STEP
RAW_SCORE_AIRFLOW_SAMPLE_COUNT = scoring_system.RAW_SCORE_AIRFLOW_SAMPLE_COUNT
RAW_SCORE_ADAPTIVE_WEIGHTS = scoring_system.RAW_SCORE_ADAPTIVE_WEIGHTS
MODEL_SCORE_CACHE_SOFT_TTL_SEC = scoring_system.MODEL_SCORE_CACHE_SOFT_TTL_SEC
MODEL_SCORE_CACHE_HARD_TTL_SEC = scoring_system.MODEL_SCORE_CACHE_HARD_TTL_SEC
CHAIN_TYPE_DAISY_CHAIN = 3
REVERSE_OPT_AVAILABLE = 1
from app.user_activity import bp as user_activity_bp
from app import issue_feedback
from app.issue_feedback import bp as issue_feedback_bp

# =========================================
# App / Config
# =========================================
from logging.config import dictConfig

dictConfig({
    'version': 1,
    'disable_existing_loggers': False,
    'formatters': { 'default': { 'format': '[%(asctime)s] %(levelname)s in %(name)s: %(message)s' } },
    'handlers': { 'wsgi': { 'class': 'logging.StreamHandler', 'stream': 'ext://sys.stdout', 'formatter': 'default' } },
    'root': { 'level': 'WARNING', 'handlers': ['wsgi'] },
    'loggers': {
        'werkzeug': {'level': 'WARNING', 'propagate': True},
        'sqlalchemy.engine': {'level': 'WARNING', 'propagate': False},
        'sqlalchemy.pool': {'level': 'WARNING', 'propagate': False},
        'curves.spectrum_builder': {'level': 'WARNING', 'propagate': True},
        'fancoolserver.spectrum': {'level': 'WARNING', 'propagate': True},
        'app.audio_services.audio_player': {'level': 'WARNING', 'propagate': True}
    }
})

app = Flask(__name__)
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=30)
app.secret_key = os.getenv('APP_SECRET', 'replace-me-in-prod')
app.config['SESSION_COOKIE_SECURE'] = os.getenv('SESSION_COOKIE_SECURE', '0') == '1'

# Setup asset manifest loader for webpack bundles
_manifest_path = os.path.join(os.path.dirname(__file__), 'static', 'dist', 'manifest.json')
_manifest_loader = ManifestLoader(_manifest_path)
_asset_url_fn = create_asset_url_helper(_manifest_loader, static_prefix='/static/app-dist')
_physics_manifest_loader = ManifestLoader(os.path.join(os.path.dirname(_manifest_path), 'fan-physics-manifest.json'))
_physics_asset_url_fn = create_asset_url_helper(_physics_manifest_loader, static_prefix='/static/app-dist')
_manifest_loader.get_asset('app.js')

@app.context_processor
def inject_asset_url():
    """Make asset_url function available in all templates."""
    return {'asset_url': _asset_url_fn}

# Serve webpack dist assets directly when running without nginx.
@app.route('/static/app-dist/<path:filename>')
def serve_app_dist(filename):
    """Serve app/static/dist assets during local development."""
    dist_dir = os.path.join(os.path.dirname(__file__), 'static', 'dist')
    return send_from_directory(dist_dir, filename)

slog = logging.getLogger('fancoolserver.spectrum')

_DEFAULT_CONDITION_DISPLAY_ORDER = [2, 3, 10, 7, 11, 1]


def _load_condition_display_order() -> list[int]:
    raw = (os.getenv('CONDITION_DISPLAY_ORDER') or '').strip()
    if not raw:
        return list(_DEFAULT_CONDITION_DISPLAY_ORDER)

    values: list[int] = []
    seen: set[int] = set()
    for token in raw.split(','):
        text = (token or '').strip()
        if not text:
            continue
        try:
            cid = int(text)
        except (TypeError, ValueError):
            app.logger.warning('Invalid CONDITION_DISPLAY_ORDER=%r; fallback to default order', raw)
            return list(_DEFAULT_CONDITION_DISPLAY_ORDER)
        if cid <= 0:
            app.logger.warning('Invalid CONDITION_DISPLAY_ORDER=%r; fallback to default order', raw)
            return list(_DEFAULT_CONDITION_DISPLAY_ORDER)
        if cid in seen:
            continue
        seen.add(cid)
        values.append(cid)

    if not values:
        app.logger.warning('Invalid CONDITION_DISPLAY_ORDER=%r; fallback to default order', raw)
        return list(_DEFAULT_CONDITION_DISPLAY_ORDER)
    return values


CONDITION_DISPLAY_ORDER = _load_condition_display_order()
WHISTLE_LEVELS = load_whistle_levels()
WHISTLE_LOW_TONALITY_THRESHOLD = load_whistle_low_tonality_threshold()


def _load_search_condition_ids() -> list[int]:
    raw = (os.getenv('SEARCH_CONDITION_IDS') or '').strip()
    if not raw:
        return []

    values: list[int] = []
    seen: set[int] = set()
    for token in raw.split(','):
        text = (token or '').strip()
        if not text:
            continue
        try:
            cid = int(text)
        except (TypeError, ValueError):
            app.logger.warning('Invalid SEARCH_CONDITION_IDS=%r; ignore search condition whitelist', raw)
            return []
        if cid <= 0:
            app.logger.warning('Invalid SEARCH_CONDITION_IDS=%r; ignore search condition whitelist', raw)
            return []
        if cid in seen:
            continue
        seen.add(cid)
        values.append(cid)

    if not values:
        app.logger.warning('Invalid SEARCH_CONDITION_IDS=%r; ignore search condition whitelist', raw)
        return []
    return values


SEARCH_CONDITION_IDS = _load_search_condition_ids()



def _on_sighup(signum, frame):
    try:
        pchip_cache.reload_curve_params_from_env()
        app.logger.info("Reloaded curve params from env via SIGHUP")
    except Exception as e:
        app.logger.exception("Reload curve params failed: %s", e)

try:
    signal.signal(signal.SIGHUP, _on_sighup)
except Exception:
    # Windows / 一些环境不支持 SIGHUP，可忽略
    pass



DB_DSN = os.getenv(
    'FANDB_DSN',
    'mysql+pymysql://appuser:12345678@127.0.0.1/FANDB?charset=utf8mb4'
)
engine = create_engine(
    DB_DSN,
    pool_pre_ping=True,
    pool_recycle=1800,
    future=True
)
# Inject engine into modules that need database access.
# spectrum_reader.set_engine() forwards to perf_model_service which forwards
# to perf_raw_source, so a single call wires up the full performance-curve stack.
spectrum_reader.set_engine(engine)

# Admin internal API configuration (for autofix service)
ADMIN_INTERNAL_BASE_URL = os.getenv('ADMIN_INTERNAL_BASE_URL', 'http://127.0.0.1:6001')
ADMIN_INTERNAL_TIMEOUT_SEC = int(os.getenv('ADMIN_INTERNAL_TIMEOUT_SEC', '10'))

TOP_QUERIES_LIMIT = 100
RECENT_LIKES_LIMIT = 30
CLICK_COOLDOWN_SECONDS = 0.5
RECENT_UPDATES_LIMIT = 100
SPECTRUM_DOCK_ENABLED = os.getenv('SPECTRUM_DOCK_ENABLED', '1') == '1'
PLAY_AUDIO_ENABLED = os.getenv('PLAY_AUDIO_ENABLED', '1') == '1'
APP_REQUIRE_UID_WHITELIST, APP_REQUIRE_PASSWORD = access_control.get_app_policy_from_env()
APP_LOGIN_MAX_ATTEMPTS = int(os.getenv('APP_LOGIN_MAX_ATTEMPTS', '5'))
APP_LOGIN_LOCK_MINUTES = int(os.getenv('APP_LOGIN_LOCK_MINUTES', '15'))

def _env_bool(name: str, default: bool = False) -> bool:
    raw = (os.getenv(name) or '').strip().lower()
    if not raw:
        return default
    return raw in ('1', 'true', 'yes', 'on')

def _env_int(name: str, default: int, minimum: int = 1) -> int:
    """Safely parse an integer environment variable, falling back to *default* on any error."""
    try:
        raw = os.getenv(name, '').strip()
        return max(minimum, int(raw)) if raw else default
    except (TypeError, ValueError):
        return default


def _ladder_condition_id(name: str) -> int | None:
    raw = (os.getenv(name) or '').strip()
    try:
        cid = int(raw)
    except ValueError:
        app.logger.warning('%s must be a positive ID in SCORE_CONDITION_IDS; ladder unavailable', name)
        return None
    if cid <= 0 or cid not in SCORE_CONDITION_IDS:
        app.logger.warning('%s must be a positive ID in SCORE_CONDITION_IDS; ladder unavailable', name)
        return None
    return cid


def _load_ladder_condition_ids() -> tuple[int | None, int | None, int | None]:
    intake = _ladder_condition_id('FAN_LADDER_INTAKE_CONDITION_ID')
    exhaust = _ladder_condition_id('FAN_LADDER_EXHAUST_CONDITION_ID')
    radiator = _ladder_condition_id('FAN_LADDER_RADIATOR_CONDITION_ID')
    if intake is not None and intake == exhaust:
        app.logger.warning('Ladder intake and exhaust condition IDs must differ; intake/exhaust ladder unavailable')
        intake = None
    return intake, exhaust, radiator


MULTI_LANG_ENABLED = _env_bool('MULTI_LANG_ENABLED', False)
app.config['FAN_GAME_ENABLED'] = _env_bool('FAN_GAME_ENABLED', False)
app.config['FAN_GAME_ENGINE'] = os.getenv('FAN_GAME_ENGINE', 'physx').strip().lower()
if app.config['FAN_GAME_ENGINE'] not in ('physx', 'legacy'):
    raise ValueError('FAN_GAME_ENGINE must be physx or legacy')
app.config['FAN_GAME_DEBUG_LOG_UPLOAD'] = _env_bool('FAN_GAME_DEBUG_LOG_UPLOAD', False)
app.config['FAN_GAME_DAILY_FINGER_COUNT'] = fan_game.parse_finger_count(
    os.getenv('FAN_GAME_DAILY_FINGER_COUNT', str(fan_game.FINGER_COUNT)))
app.config['FAN_GAME_PRICE_MULTIPLIER'] = os.getenv('FAN_GAME_PRICE_MULTIPLIER', '1').strip() or '1'
FAN_LADDER_MAX_ITEMS = min(_env_int('FAN_LADDER_MAX_ITEMS', 90), 90)
(FAN_LADDER_INTAKE_CONDITION_ID, FAN_LADDER_EXHAUST_CONDITION_ID,
 FAN_LADDER_RADIATOR_CONDITION_ID) = _load_ladder_condition_ids()
_ladder_cache_lock = threading.Lock()
_ladder_cache_build_lock = threading.Lock()
_ladder_cache_payload: dict | None = None
_ladder_hook_lock = threading.Lock()
_ladder_warmup_hook_registered = False
query_count_cache = 0
_QUERY_COUNT_CACHE_PATH = os.path.join(tempfile.gettempdir(), 'fancool_query_count_cache.json')
_QUERY_COUNT_LOCK_PATH = os.path.join(tempfile.gettempdir(), 'fancool_query_count_refresh.lock')
_QUERY_COUNT_TTL = 60  # seconds
announcement_cache: List[dict] | None = None
# Announcement state: active items, upcoming scheduled items, fingerprint, next_change_at
_announcement_state: dict = {
    'active': [],
    'upcoming': [],
    'fingerprint': '',
    'next_change_at': None,
}

# =========================================
# Middleware / Headers
# =========================================
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_for=1)
app.config['SESSION_COOKIE_HTTPONLY'] = os.getenv('SESSION_COOKIE_HTTPONLY', '1') == '1'
app.config['SESSION_COOKIE_SAMESITE'] = os.getenv('SESSION_COOKIE_SAMESITE', 'Lax')
app.config['SESSION_COOKIE_PATH'] = '/'


@app.after_request
def add_security_headers(resp):
    try:
        if request.is_secure:
            resp.headers.setdefault(
                'Strict-Transport-Security',
                'max-age=31536000; includeSubDomains; preload'
            )
        resp.headers.setdefault('X-Frame-Options', 'SAMEORIGIN')
        resp.headers.setdefault('X-Content-Type-Options', 'nosniff')
        resp.headers.setdefault('Referrer-Policy', 'strict-origin-when-cross-origin')
    except Exception:
        pass
    return resp

# =========================================
# Unified Response Helpers
# =========================================
def resp_ok(data: Any = None, message: str | None = None,
            meta: dict | None = None, http_status: int = 200):
    """Wrapper for common response helper."""
    return make_success_response(data, message, meta, http_status)


def resp_err(error_code: str, error_message: str,
             http_status: int = 400, *,
             meta: dict | None = None):
    """Wrapper for common response helper."""
    return make_error_response(error_code, error_message, http_status, meta)


def _require_internal_warmup_token():
    expected_token = (os.getenv('INTERNAL_WARMUP_TOKEN') or '').strip()
    if not expected_token:
        return None
    supplied = request.headers.get('X-Warmup-Token', '').strip()
    if not hmac.compare_digest(supplied, expected_token):
        return resp_err('UNAUTHORIZED', 'Invalid or missing X-Warmup-Token', 401)
    return None


def _app_lock_until_str(minutes: int) -> str:
    return (datetime.now() + timedelta(minutes=minutes)).strftime('%Y-%m-%d %H:%M:%S')


def _app_password_required_response(message: str | None = None):
    msg = message or '当前页面需要用户名和密码验证。'
    if (request.path or '').startswith('/api/'):
        resp = resp_err('APP_PASSWORD_REQUIRED', msg, 401)
    else:
        uid = getattr(g, '_active_uid', None)
        resp = make_response(
            render_template('access_denied.html', user_identifier=uid, error_message=msg),
            401,
        )
    resp.headers['WWW-Authenticate'] = 'Basic realm="Fancool App Access"'
    return resp




# =========================================
# Announcement meta piggyback hook
# =========================================
@app.after_request
def _inject_announcement_meta(resp):
    """Inject lightweight announcement fingerprint metadata into all successful JSON API responses.
    This lets the frontend detect announcement state changes via normal business requests.
    """
    try:
         if (
            resp.status_code == 200
            and resp.content_type
            and resp.content_type.startswith("application/json")
        ):
            # Let Flask determine when JSON is appropriate; avoid forcing JSON parsing.
            body = resp.get_json(silent=True)
            # Only proceed if the body is a JSON object (dict) with success == True.
            if isinstance(body, dict) and body.get("success") is True:
                if "meta" not in body or not isinstance(body.get("meta"), dict):
                    body["meta"] = {}
                body["meta"]["announcement_meta"] = get_announcement_meta()
                # Use Flask's JSON provider to keep encoding behavior consistent.
                resp.set_data(app.json.dumps(body))
    except Exception:
        pass
    return resp

# =========================================
# DB Helpers
# =========================================
def fetch_all(sql: str, params: dict = None) -> List[dict]:
    """Wrapper for common database fetch helper."""
    return db_fetch_all(engine, sql, params)


def exec_write(sql: str, params: dict = None):
    """Wrapper for common database write helper."""
    db_exec_write(engine, sql, params)


def _build_pair_placeholders(pairs: List[Tuple[int, int]]) -> Tuple[List[str], dict]:
    """Build parameterized tuple placeholders after coercing every ID to int."""
    tuple_placeholders, params = [], {}
    for i, (model_id, condition_id) in enumerate(pairs, start=1):
        tuple_placeholders.append(f"(:m{i}, :c{i})")
        params[f"m{i}"] = int(model_id)
        params[f"c{i}"] = int(condition_id)
    return tuple_placeholders, params


def _model_has_sweep_payload(model: Dict[str, Any]) -> bool:
    if not isinstance(model, dict):
        return False
    if model.get('has_sweep') is False:
        return False
    if model.get('has_sweep') is True:
        return True
    return audio_player.validate_model_has_frame_index(model)


def _model_supports_spectrum_payload(model: Dict[str, Any]) -> bool:
    if not isinstance(model, dict):
        return False
    if model.get('supports_spectrum') is False:
        return False
    if model.get('supports_spectrum') is True:
        return True
    centers = model.get('centers_hz') or model.get('freq_hz') or model.get('freq') or []
    bands = model.get('band_models_pchip') or []
    return bool(isinstance(centers, list) and centers and isinstance(bands, list) and bands)


def _slim_spectrum_model_for_client(model: Dict[str, Any]) -> Dict[str, Any]:
    m = model or {}
    calib = m.get('calibration') or {}
    calib_model = calib.get('calib_model') or {}
    has_sweep = _model_has_sweep_payload(m)
    supports_spectrum = _model_supports_spectrum_payload(m)
    supports_audio = has_sweep and audio_player.validate_model_has_frame_index(m)
    centers = m.get('centers_hz') or m.get('freq_hz') or m.get('freq') or []
    bands = m.get('band_models_pchip') or []
    return {
        'version': m.get('version'),
        'model_kind': m.get('model_kind') or ('full_sweep_spectrum' if supports_spectrum else 'no_sweep_calibration'),
        'preview_mode': m.get('preview_mode') or ('full_sweep' if has_sweep else 'no_sweep'),
        'has_sweep': has_sweep,
        'supports_spectrum': supports_spectrum,
        'centers_hz': centers if supports_spectrum else [],
        'band_models_pchip': bands if supports_spectrum else [],
        'rpm_min': m.get('rpm_min') if m.get('rpm_min') is not None else calib_model.get('x0'),
        'rpm_max': m.get('rpm_max') if m.get('rpm_max') is not None else calib_model.get('x1'),
        'calibration': {
            'rpm_peak': calib.get('rpm_peak'),
            'rpm_peak_tol': calib.get('rpm_peak_tol'),
            'session_delta_db': calib.get('session_delta_db'),
        },
        'anchor_presence': m.get('anchor_presence') or {},
        'supports_audio': supports_audio,
    }


def _fetch_active_audio_bindings_for_pairs(pairs: List[Tuple[int, int]]) -> Dict[Tuple[int, int], Dict[str, Any]]:
    tuple_placeholders, params = _build_pair_placeholders(pairs)
    where_pairs = ",".join(tuple_placeholders)
    binding_rows = fetch_all(f"""
        SELECT v.model_id, v.condition_id, v.audio_batch_id,
               v.perf_batch_id, v.params_json,
               v.audio_data_hash
        FROM audio_perf_binding_valid_view v
        WHERE (v.model_id, v.condition_id) IN ({where_pairs})
        ORDER BY v.model_id, v.condition_id
    """, params)
    binding_lookup: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for row in binding_rows:
        try:
            key = (int(row['model_id']), int(row['condition_id']))
        except (KeyError, TypeError, ValueError):
            continue
        binding_lookup.setdefault(key, dict(row))
    return binding_lookup


def _build_in_params(values: List[int], prefix: str) -> Tuple[str, dict]:
    """Build parameterized IN-list placeholders after coercing every value to int."""
    params = {}
    placeholders = []
    for i, value in enumerate(values or []):
        key = f'{prefix}{i}'
        placeholders.append(f':{key}')
        params[key] = int(value)
    return ','.join(placeholders), params


def _fetch_existing_pairs_from_perf(pairs: List[Tuple[int, int]]) -> set[Tuple[int, int]]:
    if not pairs:
        return set()
    tuple_placeholders, params = _build_pair_placeholders(pairs)
    rows = fetch_all(f"""
        SELECT DISTINCT model_id, condition_id
        FROM mids_cids_in_data_view
        WHERE (model_id, condition_id) IN ({",".join(tuple_placeholders)})
    """, params)
    existing = set()
    for row in rows:
        try:
            existing.add((int(row['model_id']), int(row['condition_id'])))
        except (KeyError, TypeError, ValueError):
            continue
    return existing


def _resolve_effective_condition_pairs(
    pairs: List[Tuple[int, int]],
) -> Dict[Tuple[int, int], int | None]:
    """Resolve each displayed condition to its native data condition, preferring primary data."""
    enabled_fallbacks = fetch_enabled_fallbacks(fetch_all, CONDITION_FALLBACKS)
    candidates = []
    seen = set()
    for model_id, condition_id in pairs or []:
        for candidate_cid in (condition_id, enabled_fallbacks.get(condition_id)):
            if candidate_cid is None:
                continue
            key = (int(model_id), int(candidate_cid))
            if key not in seen:
                seen.add(key)
                candidates.append(key)
    existing = _fetch_existing_pairs_from_perf(candidates)
    return select_sources(pairs, existing, enabled_fallbacks)


def _fetch_condition_ids_for_models(model_ids: List[int]) -> Dict[int, set[int]]:
    if not model_ids:
        return {}
    placeholders, params = _build_in_params(model_ids, 'mid')
    rows = fetch_all(f"""
        SELECT DISTINCT model_id, condition_id
        FROM mids_cids_in_data_view
        WHERE model_id IN ({placeholders})
    """, params)
    result: Dict[int, set[int]] = {}
    for row in rows:
        try:
            model_id = int(row['model_id'])
            condition_id = int(row['condition_id'])
        except (KeyError, TypeError, ValueError):
            continue
        result.setdefault(model_id, set()).add(condition_id)
    enabled_fallbacks = fetch_enabled_fallbacks(fetch_all, CONDITION_FALLBACKS)
    for available in result.values():
        physical_conditions = set(available)
        available.update(
            primary for primary, fallback in enabled_fallbacks.items()
            if fallback in physical_conditions
        )
    return result


def _serialize_condition_item(meta: dict) -> dict:
    return {
        'condition_id': int(meta['condition_id']),
        'condition_name_zh': meta.get('condition_name_zh'),
        'condition_name_en': meta.get('condition_name_en') or '',
        'resistance_type_zh': meta.get('resistance_type_zh'),
        'resistance_type_en': meta.get('resistance_type_en'),
        'resistance_location_zh': meta.get('resistance_location_zh'),
        'resistance_location_en': meta.get('resistance_location_en'),
    }


def _serialize_model_meta_payload(meta: dict, *, include_extended: bool = False) -> dict:
    payload = {
        'brand': meta.get('brand_name_zh') or '',
        'brand_name_zh': meta.get('brand_name_zh') or '',
        'brand_name_en': meta.get('brand_name_en') or '',
        'model': meta.get('model_name_zh') or meta.get('model_name_en') or '',
        'model_name_zh': meta.get('model_name_zh') or '',
        'model_name_en': meta.get('model_name_en') or '',
        'reference_price': meta.get('reference_price'),
        'max_speed': meta.get('max_speed'),
        'size': meta.get('size') or '',
        'thickness': meta.get('thickness') or '',
        'rgb_flags': meta.get('rgb_flags'),
        'rgb_names_zh': meta.get('rgb_names_zh') or '',
        'rgb_names_en': meta.get('rgb_names_en') or '',
        'review_zh': meta.get('review_zh') or '',
        'review_en': meta.get('review_en') or '',
        'purchase_links': [dict(link) for link in (meta.get('purchase_links') or [])],
        'whistle_value': meta.get('whistle_value'),
        'whistle_baseline_condition_id': meta.get('whistle_baseline_condition_id'),
        'whistle_points': [dict(point) for point in (meta.get('whistle_points') or [])],
        'whistle_tonality_missing': bool(meta.get('whistle_tonality_missing')),
        'whistle_data_missing': bool(meta.get('whistle_data_missing')),
    }
    if include_extended:
        payload.update({
            'bearing_type_zh': meta.get('bearing_type_zh'),
            'bearing_type_en': meta.get('bearing_type_en'),
            'speed_switch_type_name_zh': meta.get('speed_switch_type_name_zh'),
            'speed_switch_type_name_en': meta.get('speed_switch_type_name_en'),
            'stop_pwm': meta.get('stop_pwm'),
            'chain_type_name_zh': meta.get('chain_type_name_zh'),
            'chain_type_name_en': meta.get('chain_type_name_en'),
            'color_flags': meta.get('color_flags'),
            'reverse_opt': meta.get('reverse_opt'),
        })
    return payload


def _serialize_pair_display_payload(model_id: int, condition_id: int, model_meta: dict, condition_meta: dict) -> dict:
    return {
        'model_id': model_id,
        'condition_id': condition_id,
        'brand_name_zh': model_meta.get('brand_name_zh') or '',
        'brand_name_en': model_meta.get('brand_name_en') or '',
        'model_name_zh': model_meta.get('model_name_zh') or '',
        'model_name_en': model_meta.get('model_name_en') or '',
        'condition_name_zh': condition_meta.get('condition_name_zh') or '',
        'condition_name_en': condition_meta.get('condition_name_en') or '',
        'resistance_type_zh': condition_meta.get('resistance_type_zh'),
        'resistance_type_en': condition_meta.get('resistance_type_en'),
        'resistance_location_zh': condition_meta.get('resistance_location_zh'),
        'resistance_location_en': condition_meta.get('resistance_location_en'),
        'size': model_meta.get('size'),
        'thickness': model_meta.get('thickness'),
        'max_speed': model_meta.get('max_speed'),
    }

# =========================================
# Module initialization
#
# scoring_system and user_activity are extracted modules.  Both require
# fetch_all / exec_write to be defined before they can operate.  Blueprint
# registration must happen before the first request is served.
# =========================================
model_meta_cache.setup(fetch_all, logger=app.logger)
condition_meta_cache.setup(fetch_all, logger=app.logger)
scoring_system.setup(fetch_all, exec_write, app.logger, app.debug)
cache_event_handlers.setup(app.logger)
cache_event_bus.setup(engine, app.logger)
user_activity.setup(fetch_all, exec_write, engine, app.logger, recent_likes_limit=RECENT_LIKES_LIMIT)
app.register_blueprint(user_activity_bp)
purchase_links.setup(fetch_all, exec_write, app.logger)
app.register_blueprint(purchase_links.bp)
file_share.setup(fetch_all, exec_write, app.logger)
app.register_blueprint(file_share.bp)
issue_feedback.setup(fetch_all, exec_write, app.logger)
app.register_blueprint(issue_feedback_bp)
fan_game.setup(engine, app.logger, debug_access_checker=lambda uid: access_control.evaluate_uid_access(
    fetch_all, uid, service='app', require_uid=True, require_password=False,
).allowed)
app.register_blueprint(fan_game.bp)
scoring_system.start_background_threads()
cache_event_bus.start_background_consumer(cache_event_handlers.handle_event)


@app.before_request
def app_access_gate():
    path = request.path or ''
    bypass_prefix = (
        '/api/internal/',
        '/api/access/login',
        '/api/access/logout',
        '/api/access/me',
        '/static/',
        '/favicon.ico',
    )
    if any(path.startswith(p) for p in bypass_prefix):
        return None

    if not APP_REQUIRE_UID_WHITELIST and not APP_REQUIRE_PASSWORD:
        return None

    uid = user_activity.get_or_create_user_identifier()
    decision = access_control.evaluate_uid_access(
        fetch_all,
        uid,
        service='app',
        require_uid=APP_REQUIRE_UID_WHITELIST,
        require_password=APP_REQUIRE_PASSWORD,
    )
    if not decision.allowed:
        if path.startswith('/api/'):
            return resp_err(decision.reason_code or 'ACCESS_DENIED', decision.message or '访问受限', 403)
        return render_template(
            'access_denied.html',
            user_identifier=uid,
            error_message=decision.message or '访问受限',
        ), 403

    if not decision.requires_password:
        return None

    sess_uid = session.get('app_auth_user_id')
    if access_control.is_authenticated_user_allowed(decision, sess_uid):
        return None

    auth = request.authorization
    login_name = (auth.username or '').strip() if auth else ''
    password = auth.password if auth else None
    if not login_name or password is None:
        return _app_password_required_response()

    user_row = access_control.fetch_auth_user_by_login(fetch_all, login_name)
    if not user_row or int(user_row.get('is_active') or 0) != 1:
        time.sleep(0.2)
        return _app_password_required_response('用户名或密码不正确')

    locked, left_min = access_control.is_auth_user_locked(user_row)
    if locked:
        return _app_password_required_response(f'账户被临时锁定，请 {left_min} 分钟后再试')

    ok = False
    try:
        ok = check_password_hash(user_row['password_hash'], password)
    except Exception:
        ok = False

    if not ok:
        exec_write(
            """
            UPDATE auth_user
            SET failed_attempts=COALESCE(failed_attempts, 0) + 1
            WHERE id=:id
            """,
            {'id': user_row['id']},
        )
        rows2 = fetch_all("SELECT failed_attempts FROM auth_user WHERE id=:id", {'id': user_row['id']})
        curr = int(rows2[0]['failed_attempts']) if rows2 else 1
        if curr >= APP_LOGIN_MAX_ATTEMPTS:
            exec_write(
                """
                UPDATE auth_user
                SET failed_attempts=0, locked_until=:lu
                WHERE id=:id
                """,
                {'id': user_row['id'], 'lu': _app_lock_until_str(APP_LOGIN_LOCK_MINUTES)},
            )
            return _app_password_required_response(f'因多次失败，账户已锁定 {APP_LOGIN_LOCK_MINUTES} 分钟')
        exec_write(
            """
            UPDATE auth_user
            SET failed_attempts=:fa
            WHERE id=:id
            """,
            {'id': user_row['id'], 'fa': curr},
        )
        return _app_password_required_response('用户名或密码不正确')

    if not access_control.is_authenticated_user_allowed(decision, user_row['id']):
        if path.startswith('/api/'):
            return resp_err('DEVICE_BOUND_CONFLICT', '当前设备绑定账号与认证账号不一致，请联系管理员。', 403)
        return render_template(
            'access_denied.html',
            user_identifier=uid,
            error_message='当前设备绑定账号与认证账号不一致，请联系管理员。',
        ), 403

    exec_write(
        """
        UPDATE auth_user
        SET failed_attempts=0, locked_until=NULL, last_login_at=NOW()
        WHERE id=:id
        """,
        {'id': user_row['id']},
    )
    session['app_auth_user_id'] = int(user_row['id'])
    session['app_auth_login_name'] = user_row.get('login_name') or ''
    session.permanent = True
    return None


@app.get('/api/access/me')
def api_access_me():
    return resp_ok({
        'uid_whitelist_required': APP_REQUIRE_UID_WHITELIST,
        'password_required': APP_REQUIRE_PASSWORD,
        'authenticated': bool(session.get('app_auth_user_id')),
        'login_name': session.get('app_auth_login_name'),
    })


@app.post('/api/access/logout')
def api_access_logout():
    session.pop('app_auth_user_id', None)
    session.pop('app_auth_login_name', None)
    return resp_ok(message='已退出应用访问登录')


# =========================================
# Admin Internal API Client
# =========================================
def call_admin_autofix_api(audio_batch_id: str, 
                           model_id: int, 
                           condition_id: int,
                           params: dict | None = None,
                           param_hash: str | None = None) -> dict | None:
    """
    Call the admin internal autofix API to request a spectrum model rebuild.
    
    Returns:
        dict with job_id, status, reused fields on success
        None on failure (logged but not raised)
    """
    try:
        url = f"{ADMIN_INTERNAL_BASE_URL}/admin/api/internal/autofix"
        headers = {
            'Content-Type': 'application/json'
        }
        payload = {
            'audio_batch_id': audio_batch_id,
            'model_id': model_id,
            'condition_id': condition_id
        }
        if params is not None:
            payload['params'] = params
        if param_hash:
            payload['param_hash'] = param_hash
        
        app.logger.info('[admin-autofix-client] Calling %s for pair (%s, %s)', 
                       url, model_id, condition_id)
        
        response = requests.post(
            url,
            json=payload,
            headers=headers,
            timeout=ADMIN_INTERNAL_TIMEOUT_SEC
        )
        
        if response.status_code == 200:
            result = response.json()
            if result.get('success'):
                data = result.get('data', {})
                app.logger.info('[admin-autofix-client] Success: job_id=%s, reused=%s', 
                              data.get('job_id'), data.get('reused'))
                return data
            else:
                app.logger.error('[admin-autofix-client] API returned success=false: %s', 
                               result.get('error', {}).get('message'))
                return None
        else:
            app.logger.error('[admin-autofix-client] HTTP %s from admin API: %s', 
                           response.status_code, response.text[:200])
            return None
            
    except requests.exceptions.Timeout:
        app.logger.error('[admin-autofix-client] Timeout calling admin API after %ss', 
                        ADMIN_INTERNAL_TIMEOUT_SEC)
        return None
    except requests.exceptions.RequestException as e:
        app.logger.error('[admin-autofix-client] Request error: %s', e)
        return None
    except Exception as e:
        app.logger.exception('[admin-autofix-client] Unexpected error: %s', e)
        return None




def _effective_value_for_series(series_rows: list, model_id: int, condition_id: int,
                                axis: str, limit_value: float | None):
    """
    输入：某个 (model_id, condition_id) 的所有行记录（含 rpm, noise_db, airflow）
    输出：effective_x, effective_airflow, source ('raw'|'fit'), axis ('rpm'|'noise_db'),
          effective_rpm, effective_noise_db（同时返回转速和分贝，用于搜索结果联合展示）
    新版：拟合一律使用四合一模型（噪音轴用 noise_to_airflow；转速轴用 rpm_to_airflow）
    """
    ax = 'noise_db' if axis == 'noise' else axis
    rpm, noise, airflow = [], [], []
    for r in series_rows:
        rpm.append(r.get('rpm'))
        noise.append(r.get('noise_db'))
        airflow.append(r.get('airflow'))
    # 统一模型（含缓存/TTL/失效/重建）——原始点校验职责由服务层统一管理
    unified = perf_model_service.get_perf_model(model_id, condition_id) or {}
    p = (unified.get('pchip') or {})
    mdl_fit = p.get('noise_to_airflow') if ax == 'noise_db' else p.get('rpm_to_airflow')
    # 伴随轴模型：rpm轴→rpm_to_noise_db；noise轴→noise_to_rpm
    mdl_companion = p.get('rpm_to_noise_db') if ax == 'rpm' else p.get('noise_to_rpm')

    def _companion_from_fit(x_val):
        """用 PCHIP 模型计算伴随轴值（rpm↔noise_db），失败返回 None。"""
        if mdl_companion and isinstance(mdl_companion, dict):
            try:
                v = eval_pchip(mdl_companion, x_val)
                return float(v) if v is not None and math.isfinite(float(v)) else None
            except Exception:
                pass
        return None

    def _make_result(eff_x, eff_y, source, raw_companion=None):
        """构建返回 dict，同时填充 effective_rpm / effective_noise_db。"""
        comp = raw_companion
        if comp is None and source == 'fit':
            comp = _companion_from_fit(eff_x)
        if ax == 'rpm':
            eff_rpm = eff_x
            eff_noise_db = comp
        else:
            eff_rpm = comp
            eff_noise_db = eff_x
        return {
            'effective_x': eff_x, 'effective_airflow': eff_y,
            'effective_source': source, 'effective_axis': ax,
            'effective_rpm_at_point': None,
            'effective_rpm': eff_rpm,
            'effective_noise_db': eff_noise_db,
        }

    # 抽取有效原始点（用于"原始优先"和边界/落在原始点判断）
    # 同时保留伴随轴数据（noise when ax=rpm, rpm when ax=noise_db）
    xs, ys, comps = [], [], []
    src_x_arr = noise if ax == 'noise_db' else rpm
    comp_arr = rpm if ax == 'noise_db' else noise
    for x, y, c in zip(src_x_arr or [], airflow or [], comp_arr or []):
        try:
            xf = float(x) if x is not None else None
            yf = float(y) if y is not None else None
        except Exception:
            continue
        if xf is None or yf is None: continue
        if not (math.isfinite(xf) and math.isfinite(yf)): continue
        try:
            cf = float(c) if c is not None else None
            if cf is not None and not math.isfinite(cf):
                cf = None
        except Exception:
            cf = None
        xs.append(xf); ys.append(yf); comps.append(cf)
    if not xs:
        return None
    x_min, x_max = min(xs), max(xs)

    # 未限制：取原始最大风量的点
    if limit_value is None:
        idx = max(range(len(ys)), key=lambda i: ys[i])
        return _make_result(xs[idx], ys[idx], 'raw', comps[idx])

    lv = float(limit_value)
    if lv < x_min - 1e-9:
        return None
    if lv >= x_max - 1e-9:
        idxs = [i for i, x in enumerate(xs) if abs(x - x_max) < 1e-9]
        best = max(idxs, key=lambda i: ys[i])
        return _make_result(xs[best], ys[best], 'raw', comps[best])

    # 若存在原始点恰好等于 limit（噪音允许 0.05 容差）
    tol = 0.05 if ax == 'noise_db' else 0.0
    for i, x in enumerate(xs):
        if (tol == 0.0 and x == lv) or (tol > 0.0 and abs(x - lv) <= tol):
            return _make_result(x, ys[i], 'raw', comps[i])

    # 位于域内且无原始点 → 使用四合一 PCHIP 拟合
    if not (mdl_fit and isinstance(mdl_fit, dict)):
        # 回退：取最接近 limit 的原始点
        j = min(range(len(xs)), key=lambda i: abs(xs[i] - lv))
        return _make_result(xs[j], ys[j], 'raw', comps[j])
    lx = max(float(mdl_fit.get('x0') or lv), min(lv, float(mdl_fit.get('x1') or lv)))
    eff_y = eval_pchip(mdl_fit, lx)
    return _make_result(lx, float(eff_y), 'fit')


def _filter_model_ids_from_meta(
    *,
    size_values=None,
    thickness_min=None,
    thickness_max=None,
    price_min=None,
    price_max=None,
    max_speed_min=None,
    max_speed_max=None,
    rgb_mask: int | None = None,
    rgb_include_none: bool = False,
    other_features=None,
    color_mask=None,
) -> set:
    """Filter candidate model_ids using ModelMetaCache only — no SQL query."""
    all_meta = model_meta_cache.get_all_model_meta()
    _rgb_mask = 0
    try:
        _rgb_mask = int(rgb_mask or 0)
    except (TypeError, ValueError):
        _rgb_mask = 0
    _rgb_include_none = bool(rgb_include_none)
    _has_rgb_filter = _rgb_include_none or _rgb_mask > 0
    _other_set = {str(x).strip() for x in (other_features or []) if str(x).strip()}
    if _other_set & {'low_whistle', 'medium_whistle'} and (WHISTLE_LEVELS is None or WHISTLE_LOW_TONALITY_THRESHOLD is None):
        raise ValueError('啸叫等级配置无效，无法筛选')
    _sz_set = {str(v) for v in (size_values or [])}
    result = set()
    for model_id, meta in all_meta.items():
        if _other_set & {'low_whistle', 'medium_whistle'}:
            whistle_level = classify_whistle(meta, WHISTLE_LEVELS, WHISTLE_LOW_TONALITY_THRESHOLD)
            if 'low_whistle' in _other_set and whistle_level != 'low':
                continue
            if 'medium_whistle' in _other_set and whistle_level == 'high':
                continue
        if _sz_set:
            try:
                if str(meta.get('size') or '') not in _sz_set:
                    continue
            except (TypeError, ValueError):
                continue
        if thickness_min is not None and thickness_max is not None:
            try:
                t = int(meta.get('thickness') or 0)
                if not (thickness_min <= t <= thickness_max):
                    continue
            except (TypeError, ValueError):
                continue
        if price_min is not None and price_max is not None:
            try:
                p = float(meta.get('reference_price') or 0)
                if not (price_min <= p <= price_max):
                    continue
            except (TypeError, ValueError):
                continue
        if max_speed_min is not None and max_speed_max is not None:
            try:
                ms = int(meta.get('max_speed') or 0)
                if not (max_speed_min <= ms <= max_speed_max):
                    continue
            except (TypeError, ValueError):
                continue
        if _has_rgb_filter:
            try:
                flags = int(meta.get('rgb_flags') or 0)
            except (TypeError, ValueError):
                flags = 0
            rgb_matched = False
            if _rgb_include_none and flags == 0:
                rgb_matched = True
            if _rgb_mask > 0 and (flags & _rgb_mask) != 0:
                rgb_matched = True
            if not rgb_matched:
                continue
        if 'speed_switch' in _other_set:
            try:
                ss_id = int(meta.get('speed_switch_type_id') or 0)
                if ss_id <= 0:
                    continue
            except (TypeError, ValueError):
                continue
        if 'chain' in _other_set:
            try:
                if int(meta.get('chain_type_id') or 0) != CHAIN_TYPE_DAISY_CHAIN:
                    continue
            except (TypeError, ValueError):
                continue
        if 'stop_pwm' in _other_set:
            raw_stop_pwm = meta.get('stop_pwm')
            if raw_stop_pwm is None or str(raw_stop_pwm).strip() == '':
                continue
        if 'DBB' in _other_set or 'no-DBB' in _other_set:
            bearing = str(meta.get('bearing') or '').strip().upper()
            if 'DBB' in _other_set and bearing != 'DBB':
                continue
            if 'no-DBB' in _other_set and bearing == 'DBB':
                continue
        if color_mask:
            try:
                cf = int(meta.get('color_flags') or 0)
                if (cf & color_mask) == 0:
                    continue
            except (TypeError, ValueError):
                continue
        if 'reverse_opt' in _other_set:
            try:
                if int(meta.get('reverse_opt') or 0) != REVERSE_OPT_AVAILABLE:
                    continue
            except (TypeError, ValueError):
                continue
        result.add(model_id)
    return result


def search_fans_by_condition_with_fit(condition_id=None, sort_by='none', sort_value=None,
                         size_values=None, thickness_min=None, thickness_max=None,
                         price_min=None, price_max=None,
                         rgb_mask: int | None = None,
                         rgb_include_none: bool = False,
                         other_features=None,
                         color_mask=None,
                         max_speed_min=None, max_speed_max=None,
                         limit=200) -> list[dict]:
    """
    Search fans by condition using ModelMetaCache for attribute filtering
    and fan_performance_data narrow fact table for curve data.
    No dependency on general_view.
    """
    if condition_id is None:
        return []
    condition_id = int(condition_id)
    condition_meta = condition_meta_cache.get_condition_meta(condition_id)
    if not condition_meta:
        return []

    # Step 1: Filter candidate model IDs from ModelMetaCache
    candidate_model_ids = _filter_model_ids_from_meta(
        size_values=size_values,
        thickness_min=thickness_min,
        thickness_max=thickness_max,
        price_min=price_min,
        price_max=price_max,
        max_speed_min=max_speed_min,
        max_speed_max=max_speed_max,
        rgb_mask=rgb_mask,
        rgb_include_none=rgb_include_none,
        other_features=other_features,
        color_mask=color_mask,
    )
    if not candidate_model_ids:
        return []

    # Step 2: Query both primary and configured fallback conditions.
    placeholders, params = _build_in_params(list(candidate_model_ids), 'mid')
    source_condition_ids = [condition_id]
    fallback_cid = fetch_enabled_fallbacks(fetch_all, CONDITION_FALLBACKS).get(condition_id)
    if fallback_cid is not None:
        source_condition_ids.append(fallback_cid)
    cid_placeholders, cid_params = _build_in_params(source_condition_ids, 'cid')
    params.update(cid_params)
    sql = f"""
      SELECT p.model_id, p.condition_id, p.rpm, p.airflow_cfm AS airflow, p.noise_db
      FROM fan_performance_data p
      WHERE p.is_valid = 1 AND p.condition_id IN ({cid_placeholders})
        AND p.model_id IN ({placeholders})
        AND EXISTS (
            SELECT 1 FROM mids_cids_in_data_view v
            WHERE v.model_id = p.model_id AND v.condition_id = p.condition_id
        )
      ORDER BY p.model_id, p.rpm
    """
    rows = fetch_all(sql, params)

    # Step 3: Group rows by (model_id, condition_id)
    groups: Dict[Tuple[int, int], dict] = {}
    for r in rows:
        mid = int(r['model_id'])
        cid = int(r['condition_id'])
        key = (mid, cid)
        g = groups.setdefault(key, {'rows': [], 'max_noise_db': None, '_max_test_rpm': None})
        g['rows'].append({'rpm': r['rpm'], 'noise_db': r['noise_db'], 'airflow': r['airflow']})
        try:
            if r['rpm'] is not None:
                rpm_int = int(r['rpm'])
                if g['_max_test_rpm'] is None or g['_max_test_rpm'] < rpm_int:
                    g['_max_test_rpm'] = rpm_int
                    g['max_noise_db'] = r.get('noise_db')
        except Exception:
            pass

    # Step 4: Prefer primary data per model, using fallback only when primary is absent.
    all_model_ids = list({mid for mid, _ in groups})
    model_meta_map = model_meta_cache.get_many_model_meta(all_model_ids)
    condition_meta = condition_meta or {}

    axis = 'rpm' if sort_by in ('rpm', 'none', 'condition_score') else 'noise_db'
    lv = None if sort_by in ('none', 'condition_score') else float(sort_value)

    items = []
    for mid in all_model_ids:
        source_cid = condition_id if (mid, condition_id) in groups else fallback_cid
        if source_cid is None or (mid, source_cid) not in groups:
            continue
        g = groups[(mid, source_cid)]
        eff = _effective_value_for_series(g['rows'], mid, source_cid, axis, lv)
        if not eff:
            continue
        meta = model_meta_map.get(mid) or {}
        items.append({
            'model_id': mid, 'condition_id': condition_id,
            'brand_name_zh': meta.get('brand_name_zh') or '',
            'brand_name_en': meta.get('brand_name_en') or '',
            'model_name_zh': meta.get('model_name_zh') or '',
            'model_name_en': meta.get('model_name_en') or '',
            'condition_name_zh': condition_meta.get('condition_name_zh') or '',
            'condition_name_en': condition_meta.get('condition_name_en') or '',
            'size': meta.get('size') or '',
            'thickness': meta.get('thickness') or '',
            'like_count': 0,
            'effective_airflow': eff['effective_airflow'],
            'effective_x': eff['effective_x'],
            'effective_axis': eff['effective_axis'],
            'effective_source': eff['effective_source'],
            'effective_rpm': eff.get('effective_rpm'),
            'effective_noise_db': eff.get('effective_noise_db'),
            'max_airflow': eff['effective_airflow'],
            'max_speed': meta.get('max_speed'),
            'max_noise_db': g.get('max_noise_db'),
            'reference_price': meta.get('reference_price'),
            'rgb_flags': meta.get('rgb_flags'),
            'rgb_names_zh': meta.get('rgb_names_zh') or '',
            'rgb_names_en': meta.get('rgb_names_en') or '',
            'bearing_type_zh': meta.get('bearing_type_zh'),
            'bearing_type_en': meta.get('bearing_type_en'),
            'speed_switch_type_id': meta.get('speed_switch_type_id'),
            'speed_switch_type_name_zh': meta.get('speed_switch_type_name_zh'),
            'speed_switch_type_name_en': meta.get('speed_switch_type_name_en'),
            'stop_pwm': meta.get('stop_pwm'),
            'chain_type_id': meta.get('chain_type_id'),
            'chain_type_name_zh': meta.get('chain_type_name_zh'),
            'chain_type_name_en': meta.get('chain_type_name_en'),
            'color_flags': meta.get('color_flags'),
            'reverse_opt': meta.get('reverse_opt'),
            'caution': int(meta.get('caution') or 0),
        })

    items.sort(key=lambda r: (r['effective_airflow'] if r['effective_airflow'] is not None else -1e9, r['model_id']), reverse=True)
    return items[:limit]


def search_fans_composite(size_values=None, thickness_min=None, thickness_max=None,
                           price_min=None, price_max=None,
                           rgb_mask: int | None = None,
                           rgb_include_none: bool = False,
                           other_features=None,
                           color_mask=None,
                           max_speed_min=None, max_speed_max=None,
                           limit=200) -> list[dict]:
    """
    Search fans in 综合评分 (composite score) mode.
    No condition filter — returns one row per distinct model using ModelMetaCache only.
    No dependency on available_models_info_view.
    """
    candidate_model_ids = _filter_model_ids_from_meta(
        size_values=size_values,
        thickness_min=thickness_min,
        thickness_max=thickness_max,
        price_min=price_min,
        price_max=price_max,
        max_speed_min=max_speed_min,
        max_speed_max=max_speed_max,
        rgb_mask=rgb_mask,
        rgb_include_none=rgb_include_none,
        other_features=other_features,
        color_mask=color_mask,
    )
    if not candidate_model_ids:
        return []

    model_meta_map = model_meta_cache.get_many_model_meta(list(candidate_model_ids))

    items = []
    for mid, meta in model_meta_map.items():
        items.append({
            'model_id': mid,
            'brand_name_zh': meta.get('brand_name_zh') or '',
            'brand_name_en': meta.get('brand_name_en') or '',
            'model_name_zh': meta.get('model_name_zh') or '',
            'model_name_en': meta.get('model_name_en') or '',
            'size': meta.get('size') or '',
            'thickness': meta.get('thickness') or '',
            'max_speed': meta.get('max_speed'),
            'reference_price': meta.get('reference_price'),
            'rgb_flags': meta.get('rgb_flags'),
            'rgb_names_zh': meta.get('rgb_names_zh') or '',
            'rgb_names_en': meta.get('rgb_names_en') or '',
            'bearing_type_zh': meta.get('bearing_type_zh'),
            'bearing_type_en': meta.get('bearing_type_en'),
            'speed_switch_type_id': meta.get('speed_switch_type_id'),
            'speed_switch_type_name_zh': meta.get('speed_switch_type_name_zh'),
            'speed_switch_type_name_en': meta.get('speed_switch_type_name_en'),
            'stop_pwm': meta.get('stop_pwm'),
            'chain_type_id': meta.get('chain_type_id'),
            'chain_type_name_zh': meta.get('chain_type_name_zh'),
            'chain_type_name_en': meta.get('chain_type_name_en'),
            'color_flags': meta.get('color_flags'),
            'reverse_opt': meta.get('reverse_opt'),
            'caution': int(meta.get('caution') or 0),
            'condition_id': None,
            'like_count': 0,
            'effective_airflow': None,
            'effective_x': None,
            'effective_axis': None,
            'effective_source': None,
            'max_airflow': None,
            'max_noise_db': None,
        })
    return items[:limit]




def _safe_finite_float(value):
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _build_baseline_overlays_for_conditions(
    condition_ids: List[int],
) -> Dict[str, dict]:
    """Return per-condition baseline overlay metadata (formula + valid dB interval only)."""
    wanted = {int(cid) for cid in (condition_ids or [])}
    if not wanted:
        return {}

    with _cond_denom_lock:
        snapshot = {cid: dict(_cond_denom_cache.get(cid) or {}) for cid in wanted}

    overlays: Dict[str, dict] = {}
    for cid in sorted(wanted):
        entry = snapshot.get(cid) or {}
        fit = entry.get('baseline_fit') if isinstance(entry.get('baseline_fit'), dict) else {}
        intercept = _safe_finite_float(fit.get('intercept'))
        slope = _safe_finite_float(fit.get('slope'))
        valid_db_min = _safe_finite_float(entry.get('valid_db_min'))
        valid_db_max = _safe_finite_float(entry.get('valid_db_max'))

        available = (
            intercept is not None
            and slope is not None
            and valid_db_min is not None
            and valid_db_max is not None
            and valid_db_max > valid_db_min
        )

        overlays[str(cid)] = {
            'available': bool(available),
            'fit_type': 'exp_ln' if available else None,
            'parameters': {
                'intercept': intercept,
                'slope': slope,
            } if available else None,
            'valid_db_min': valid_db_min,
            'valid_db_max': valid_db_max,
            'target_chart': 'airflow_vs_db_main',
            'interactive': False,
            'exclude_from_fit_panel': True,
        }
    return overlays


@app.post('/api/curves')
def api_curves():
    """
    返回 canonicalSeries：
      series: [
        {
          key, model_id, condition_id,
          data: { rpm:[], noise_db:[], airflow:[] },
          anchor_selection: { version, indices:[], records:[] },
          pchip: { rpm_to_airflow, rpm_to_noise_db, noise_to_rpm, noise_to_airflow }
        }, ...
      ]
      missing: [ {model_id, condition_id}, ... ]
      baseline_overlays: {
        "<condition_id>": {
          available, fit_type, parameters, valid_db_min, valid_db_max,
          target_chart, interactive, exclude_from_fit_panel
        }, ...
      }
    说明：
      - 不再返回顶层 rpm/noise_db/airflow，也不使用 -1 作为占位。
      - data.* 数组中允许出现 None（例如缺失的噪音或转速），前端会在渲染前清洗。
      - baseline_overlays 仅返回基线公式参数与有效评分区间，不返回采样点。
    """
    try:
      data = request.get_json(force=True, silent=True) or {}
      raw_pairs = data.get('pairs') or []
      uniq = _parse_score_condition_pairs(raw_pairs)

      # 空集合：直接返回空 series
      if not uniq:
          return resp_ok({'series': [], 'missing': [], 'baseline_overlays': {}})

      effective_conditions = _resolve_effective_condition_pairs(uniq)
      source_pairs = sorted({
          (mid, source_cid) for (mid, _), source_cid in effective_conditions.items()
          if source_cid is not None
      })
      # Unified curve caches are keyed by the native data condition.
      perf_map = spectrum_reader.build_performance_pchips(source_pairs)

      # 计算缺失集合（perf cache 中没有 raw 数据的视为缺失）
      missing = []
      for mid, cid in uniq:
          source_cid = effective_conditions[(mid, cid)]
          key = f'{mid}_{source_cid}'
          perf = (perf_map.get(key) or {}) if source_cid is not None else {}
          if not perf.get('raw'):
              missing.append({'model_id': mid, 'condition_id': cid})

      baseline_overlays = _build_baseline_overlays_for_conditions(
          [cid for _, cid in uniq],
      )

      series = []
      for mid, cid in uniq:
          source_cid = effective_conditions[(mid, cid)]
          if source_cid is None:
              continue
          k = f"{mid}_{source_cid}"
          perf = perf_map.get(k)
          if not perf:
              continue
          raw = perf.get('raw') or {}
          if not raw:
              continue

          # 四合一 PCHIP
          pset = (perf.get('pchip') or {})
          supports_audio = perf.get('supports_audio', False)

          # 原始锚点直接从 perf cache raw 块读取
          rpm_arr      = raw.get('rpm') or []
          noise_arr    = raw.get('noise_db') or []
          air_arr      = raw.get('airflow') or []
          pressure_arr = raw.get('pressure_mmh2o') or []

          # sone 为 DB 行级 noise_sone 原值（NULL→None；0 为有效值），
          # 不再由 rpm_to_sone 求值生成坐标。
          sone_raw = raw.get('noise_sone') or []
          sone_arr = []
          for i in range(len(rpm_arr)):
              sv = _safe_finite_float(sone_raw[i]) if i < len(sone_raw) else None
              sone_arr.append(sv if sv is not None and sv >= 0 else None)
          if all(v is None for v in sone_arr):
              sone_arr = []

          series.append(dict(
              key=f'{mid}_{cid}',
              model_id=mid,
              condition_id=cid,
              source_condition_id=source_cid,
              anchor_selection=perf.get('anchor_selection'),
              data={
                  'rpm': [_safe_finite_float(v) for v in rpm_arr],
                  'noise_db': [_safe_finite_float(v) for v in noise_arr],
                  'noise_sone': sone_arr,
                  'airflow': [_safe_finite_float(v) for v in air_arr],
                  'pressure_mmh2o': [_safe_finite_float(v) for v in pressure_arr],
                  'tonality': [_safe_finite_float(v) for v in (raw.get('tonality') or [])],
              },
              pchip={
                  'rpm_to_airflow':   pset.get('rpm_to_airflow'),
                  'rpm_to_noise_db':  pset.get('rpm_to_noise_db'),
                  'noise_to_rpm':     pset.get('noise_to_rpm'),
                  'noise_to_airflow': pset.get('noise_to_airflow'),
                  'rpm_to_sone':      pset.get('rpm_to_sone'),
                  'sone_to_rpm':      pset.get('sone_to_rpm'),
                  'sone_to_airflow':  pset.get('sone_to_airflow'),
              },
              supports_audio=supports_audio
          ))

      return resp_ok({'series': series, 'missing': missing, 'baseline_overlays': baseline_overlays})
    except Exception as e:
      app.logger.exception(e)
      return resp_err('INTERNAL_ERROR', f'后端异常: {e}', 500)


# NEW: 通过 (model_id, condition_id) 批量获取显示所需元信息（品牌名、型号名、工况名等）
@app.post('/api/meta_by_ids')
def api_meta_by_ids():
    try:
        data = request.get_json(force=True, silent=True) or {}
        raw_pairs = data.get('pairs') or []
        uniq = _parse_score_condition_pairs(raw_pairs)
        if not uniq:
            return resp_ok({'items': []})
        effective_conditions = _resolve_effective_condition_pairs(uniq)
        existing_pairs = {
            pair for pair, source_cid in effective_conditions.items()
            if source_cid is not None
        }
        model_meta_map = model_meta_cache.get_many_model_meta([mid for mid, _ in uniq])
        condition_meta_map = condition_meta_cache.get_many_condition_meta([cid for _, cid in uniq])
        items = []
        for model_id, condition_id in sorted(existing_pairs):
            model_meta = model_meta_map.get(model_id)
            condition_meta = condition_meta_map.get(condition_id)
            if not model_meta or not condition_meta:
                continue
            items.append(_serialize_pair_display_payload(model_id, condition_id, model_meta, condition_meta))
        return resp_ok({'items': items})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', f'meta_by_ids 异常: {e}', 500)

# =========================================
# Search
# =========================================
def _enrich_search_results(results, searched_cid):
    # Enrich results with model-score cache data (composite_score, condition_scores, condition_score)
    # and condition heat / like / query counts from the canonical shared facts cache.
    RADAR_CIDS_LIST = [cid for cid in _RADAR_CIDS if cid != 0]

    # Heat data comes directly from the canonical facts cache (profile-independent).
    _cf = get_canonical_facts()
    facts_lookup: dict = _cf.get('model_lookup') or {}

    model_meta_map = model_meta_cache.get_many_model_meta(
        [item.get('model_id') for item in results]
    )

    for item in results:
        mid = item['model_id']
        facts = facts_lookup.get(mid)

        # Heat / like / query counts from canonical facts (profile-independent)
        if facts:
            heat_score      = facts.get('heat_score', 0)
            condition_heat  = facts.get('condition_heat',  {cid: 0 for cid in RADAR_CIDS_LIST})
            condition_likes = facts.get('condition_likes', {cid: 0 for cid in RADAR_CIDS_LIST})
            total_queries   = facts.get('query_count', 0)
            total_likes     = facts.get('like_count',  0)
            lighting_like_count = facts.get('lighting_like_count', 0)
            radar_add_count = facts.get('radar_add_count', 0)
        else:
            heat_score      = 0
            condition_heat  = {cid: 0 for cid in RADAR_CIDS_LIST}
            condition_likes = {cid: 0 for cid in RADAR_CIDS_LIST}
            total_queries   = 0
            total_likes     = 0
            lighting_like_count = 0
            radar_add_count = 0

        # Score data from canonical model-score cache.
        model_score_entry = _get_canonical_model_score(mid)
        composite_score = None
        condition_scores: dict = {}
        item_condition_score = None
        if model_score_entry:
            composite_score = model_score_entry.get('composite_score')
            cond_scores = model_score_entry.get('conditions') or {}
            for cid_r in RADAR_CIDS_LIST:
                cd = cond_scores.get(cid_r)
                raw = cd.get('score_total') if cd else None
                try:
                    condition_scores[cid_r] = int(raw) if raw is not None else None
                except (TypeError, ValueError):
                    condition_scores[cid_r] = None
            # Score for the searched condition (not used in composite mode)
            s_cid = searched_cid if searched_cid is not None else item.get('condition_id')
            if s_cid is not None:
                cd_s = cond_scores.get(s_cid)
                raw_s = cd_s.get('score_total') if cd_s else None
                try:
                    item_condition_score = int(raw_s) if raw_s is not None else None
                except (TypeError, ValueError):
                    item_condition_score = None
        item['composite_score'] = int(composite_score) if composite_score is not None else None
        item['condition_scores'] = condition_scores
        item['condition_likes'] = condition_likes
        item['condition_score'] = item_condition_score
        item['condition_heat'] = condition_heat
        item['heat_score'] = heat_score
        item['query_count'] = total_queries
        item['like_count'] = total_likes
        item['lighting_like_count'] = lighting_like_count
        item['radar_add_count'] = radar_add_count
        model_meta = model_meta_map.get(mid)
        if isinstance(model_meta, dict):
            item['brand_name_zh'] = model_meta.get('brand_name_zh') or item.get('brand_name_zh') or ''
            item['brand_name_en'] = model_meta.get('brand_name_en') or item.get('brand_name_en') or ''
            item['model_name_zh'] = model_meta.get('model_name_zh') or item.get('model_name_zh') or ''
            item['model_name_en'] = model_meta.get('model_name_en') or item.get('model_name_en') or ''
            item['size'] = model_meta.get('size') if model_meta.get('size') is not None else item.get('size')
            item['thickness'] = model_meta.get('thickness') if model_meta.get('thickness') is not None else item.get('thickness')
            item['max_speed'] = model_meta.get('max_speed') if model_meta.get('max_speed') is not None else item.get('max_speed')
            item['reference_price'] = model_meta.get('reference_price') if model_meta.get('reference_price') is not None else item.get('reference_price')
            item['rgb_flags'] = model_meta.get('rgb_flags')
            item['rgb_names_zh'] = model_meta.get('rgb_names_zh') or ''
            item['rgb_names_en'] = model_meta.get('rgb_names_en') or ''
            item['bearing_type_zh'] = model_meta.get('bearing_type_zh')
            item['bearing_type_en'] = model_meta.get('bearing_type_en')
            item['speed_switch_type_name_zh'] = model_meta.get('speed_switch_type_name_zh')
            item['speed_switch_type_name_en'] = model_meta.get('speed_switch_type_name_en')
            item['stop_pwm'] = model_meta.get('stop_pwm')
            item['chain_type_name_zh'] = model_meta.get('chain_type_name_zh')
            item['chain_type_name_en'] = model_meta.get('chain_type_name_en')
            item['color_flags'] = model_meta.get('color_flags')
            item['reverse_opt'] = model_meta.get('reverse_opt')
            item['caution'] = int(model_meta.get('caution') or 0)
            item['purchase_links'] = list(model_meta.get('purchase_links') or [])


@app.post('/api/guided_fan_search')
def api_guided_fan_search():
    """Search using configured condition mappings and advanced-search filters."""
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return resp_err('GUIDED_SEARCH_INVALID', '请求格式不正确')
    scenario = data.get('scenario', 'any')
    scenarios = {'any', 'intake', 'exhaust', 'radiator_push', 'radiator_pull',
                 'tower_normal', 'tower_dual_single', 'tower_dual_double',
                 'tower_thick_single', 'tower_thick_double'}
    if not isinstance(scenario, str) or scenario not in scenarios:
        return resp_err('GUIDED_SEARCH_INVALID', '用途不正确')
    sizes = data.get('size_values', [])
    if not isinstance(sizes, list) or any(not isinstance(s, str) or not s.isdigit() for s in sizes):
        return resp_err('GUIDED_SEARCH_INVALID', '尺寸格式不正确')
    speed_preference = data.get('speed_preference', 'any')
    if not isinstance(speed_preference, str) or speed_preference not in ('any', 'performance', 'quiet'):
        return resp_err('GUIDED_SEARCH_INVALID', '转速偏好不正确')
    if speed_preference != 'any' and (len(sizes) != 1 or sizes[0] not in ('120', '140')):
        return resp_err('GUIDED_SEARCH_INVALID', '转速筛选需要指定 120 mm 或 140 mm 尺寸')
    speed_bounds = {'120': {'performance': (2800, 9999), 'quiet': (1, 2500)},
                    '140': {'performance': (2400, 9999), 'quiet': (1, 2000)}}
    speed_min, speed_max = speed_bounds[sizes[0]][speed_preference] if speed_preference != 'any' else (1, 9999)
    try:
        thickness_max = data.get('thickness_max', 50)
        price_min = data.get('price_min', 0)
        price_max = data.get('price_max', 999)
        rgb_mask = data.get('rgb_mask', 0)
        color_mask = data.get('color_mask', 0)
        if any(isinstance(v, bool) or not isinstance(v, int) for v in
               (thickness_max, price_min, price_max, rgb_mask, color_mask) if v is not None):
            raise ValueError('invalid integer')
        if thickness_max is None or not 1 <= thickness_max <= 99:
            raise ValueError('invalid thickness')
        if any(v is None or not 0 <= v <= 999 for v in (price_min, price_max)):
            raise ValueError('invalid price')
        if price_min is not None and price_max is not None and price_min > price_max:
            raise ValueError('invalid price range')
        if rgb_mask is None or rgb_mask < 0:
            raise ValueError('invalid RGB mask')
        if color_mask not in (0, 1, 2):
            raise ValueError('invalid color mask')
    except ValueError:
        return resp_err('GUIDED_SEARCH_INVALID', '筛选条件不正确')
    rgb_none = data.get('rgb_include_none', False)
    if not isinstance(rgb_none, bool) or (rgb_none and rgb_mask):
        return resp_err('GUIDED_SEARCH_INVALID', '灯光筛选条件不正确')

    whistle = data.get('whistle', 'any')
    if not isinstance(whistle, str) or whistle not in ('any', 'low', 'medium'):
        return resp_err('GUIDED_SEARCH_INVALID', '啸叫筛选条件不正确')
    if scenario == 'radiator_pull' and whistle == 'any':
        whistle = 'medium'
    if whistle != 'any' and (WHISTLE_LEVELS is None or WHISTLE_LOW_TONALITY_THRESHOLD is None):
        return resp_err('GUIDED_SEARCH_CONFIG', '啸叫等级配置无效，无法筛选', 503)
    other_features = [] if whistle == 'any' else [f'{whistle}_whistle']
    all_meta = model_meta_cache.get_all_model_meta()
    def included_in_guided(item):
        tier = (all_meta.get(item['model_id']) or {}).get('tier_list')
        try:
            return int(tier) == 1 if tier not in (None, '') else True
        except (TypeError, ValueError):
            return True
    filters = dict(size_values=sizes or None, thickness_min=1, thickness_max=thickness_max,
                   price_min=price_min, price_max=price_max, max_speed_min=speed_min, max_speed_max=speed_max,
                   rgb_mask=rgb_mask or None, rgb_include_none=rgb_none,
                   color_mask=color_mask or None,
                   other_features=other_features or None, limit=len(all_meta))
    search_payload = dict(size_values=sizes, thickness_min='1', thickness_max=str(thickness_max),
                          price_min=str(price_min), price_max=str(price_max),
                          max_speed_min=str(speed_min), max_speed_max=str(speed_max), rgb_mask=rgb_mask,
                          rgb_include_none=rgb_none, color_mask=color_mask, other_features=other_features)
    try:
        if scenario == 'any':
            results = search_fans_composite(**filters)
            results = [item for item in results if included_in_guided(item)]
            _enrich_search_results(results, None)
            for item in results:
                item['recommendation_score'] = item.get('composite_score')
            results.sort(key=lambda item: scoring_system.composite_score_sort_key(
                item.get('composite_score'), item.get('model_id', 0), item.get('reference_price')))
            search_payload['composite_mode'] = True
        else:
            rows = fetch_all("""
                SELECT s.condition_key, s.weight, s.is_primary, c.condition_id
                FROM guided_scenario_condition s
                JOIN guided_condition c ON c.condition_key = s.condition_key
                WHERE s.scenario_key = :scenario
                ORDER BY s.is_primary DESC, s.condition_key
            """, {'scenario': scenario})
            expected_count = 2 if scenario == 'tower_thick_single' else 1
            if len(rows) != expected_count or sum(int(row['is_primary']) for row in rows) != 1:
                return resp_err('GUIDED_SEARCH_CONFIG', '引导工况映射未配置完整，请联系管理员', 503)
            mapping = []
            for row in rows:
                cid = row['condition_id']
                weight = float(row['weight'])
                if cid is None or not math.isfinite(weight) or weight <= 0:
                    return resp_err('GUIDED_SEARCH_CONFIG', '引导工况映射未配置完整，请联系管理员', 503)
                cid = int(cid)
                if cid not in SCORE_CONDITION_IDS or not condition_meta_cache.get_condition_meta(cid):
                    return resp_err('GUIDED_SEARCH_CONFIG', '引导工况不在有效评分工况中，请联系管理员', 503)
                if row['is_primary'] and SEARCH_CONDITION_IDS and cid not in SEARCH_CONDITION_IDS:
                    return resp_err('GUIDED_SEARCH_CONFIG', '引导主工况不在高级搜索白名单中，请联系管理员', 503)
                mapping.append((cid, weight))
            primary = int(rows[0]['condition_id'])
            candidates = {}
            for cid, _weight in mapping:
                for item in search_fans_by_condition_with_fit(condition_id=cid, sort_by='condition_score', **filters):
                    if included_in_guided(item):
                        candidates.setdefault(item['model_id'], item)
            results = list(candidates.values())
            _enrich_search_results(results, primary)
            for item in results:
                canonical = _get_canonical_model_score(item['model_id']) or {}
                conditions = canonical.get('conditions') or {}
                values = []
                for cid, weight in mapping:
                    raw = (conditions.get(cid) or {}).get('score_total')
                    if raw is not None and math.isfinite(float(raw)):
                        values.append((float(raw), weight))
                item['recommendation_score'] = (item.get('condition_score') if len(mapping) == 1 else
                    (sum(score * weight for score, weight in values) / sum(weight for _, weight in values)
                     if values else None))
                item['recommendation_incomplete'] = len(values) < len(mapping)
            results.sort(key=lambda item: scoring_system.score_price_model_sort_key(
                item['recommendation_score'], item.get('reference_price'), item['model_id']))
            search_payload.update(condition_id=primary, composite_mode=False, sort_by='condition_score')
        for item in results:
            item['whistle_missing'] = _safe_finite_float((all_meta.get(item['model_id']) or {}).get('whistle_value')) is None
        return resp_ok({'search_results': results[:200], 'search_payload': search_payload})
    except Exception:
        app.logger.exception('guided search failed')
        return resp_err('GUIDED_SEARCH_CONFIG', '引导筛选暂不可用，请检查工况映射配置', 503)


@app.route('/api/search_fans', methods=['POST'])
def api_search_fans():
    try:
        data = request.get_json(force=True, silent=True) or {}
        # Filter mode
        composite_mode = bool(data.get('composite_mode'))
        raw_condition_id = data.get('condition_id')

        # Size: accepts size_values only
        raw_size_values = data.get('size_values')
        size_values: list[str] = []
        if raw_size_values is not None:
            if not isinstance(raw_size_values, (list, tuple)):
                return resp_err('SEARCH_INVALID_SIZE_VALUES', 'size_values 必须是列表')
            size_values = [str(v).strip() for v in raw_size_values if str(v).strip() and str(v).strip() != '不限']

        thickness_min = (data.get('thickness_min') or '').strip()
        thickness_max = (data.get('thickness_max') or '').strip()
        sort_by = (data.get('sort_by') or 'none').strip()
        sort_value_raw = (data.get('sort_value') or '').strip()

        # 参考价格区间（默认 0-999），仅 0~999 的整数
        price_min_raw = (data.get('price_min') or '0').strip()
        price_max_raw = (data.get('price_max') or '999').strip()

        # RGB: rgb_mask + rgb_include_none (OR semantics)
        if 'rgb_type_ids' in data:
            return resp_err('SEARCH_DEPRECATED_RGB_FILTER', '请使用 rgb_mask / rgb_include_none 进行 RGB 筛选 (use rgb_mask / rgb_include_none)')
        raw_rgb_mask = data.get('rgb_mask')
        rgb_mask = 0
        if raw_rgb_mask not in (None, ''):
            try:
                rgb_mask = int(raw_rgb_mask)
            except (TypeError, ValueError):
                return resp_err('SEARCH_INVALID_RGB_MASK', 'rgb_mask 必须是非负整数')
            if rgb_mask < 0:
                return resp_err('SEARCH_INVALID_RGB_MASK', 'rgb_mask 必须是非负整数')
        raw_rgb_include_none = data.get('rgb_include_none')
        if isinstance(raw_rgb_include_none, str):
            rgb_include_none = raw_rgb_include_none.strip().lower() in ('1', 'true', 'yes', 'on')
        else:
            rgb_include_none = bool(raw_rgb_include_none)

        raw_color_mask = data.get('color_mask')
        color_mask = None
        if raw_color_mask not in (None, ''):
            try:
                color_mask = int(raw_color_mask) & 15
            except (TypeError, ValueError):
                color_mask = None
        if color_mask == 15:
            color_mask = None

        # Semantic "other" filters (single source of truth)
        raw_other_features = data.get('other_features')
        if raw_other_features is not None and not isinstance(raw_other_features, (list, tuple)):
            return resp_err('SEARCH_INVALID_OTHER_FEATURES', 'other_features 必须是列表')
        other_features_set = {
            str(x).strip()
            for x in (raw_other_features or [])
            if str(x).strip()
        }
        allowed_other_features = {'reverse_opt', 'speed_switch', 'chain', 'DBB', 'no-DBB', 'stop_pwm', 'low_whistle', 'medium_whistle'}
        invalid_other_features = sorted(other_features_set - allowed_other_features)
        if invalid_other_features:
            allowed_features = ', '.join(sorted(allowed_other_features))
            return resp_err(
                'SEARCH_INVALID_OTHER_FEATURES',
                f'other_features 包含无效选项: {", ".join(invalid_other_features)}；允许值: {allowed_features}'
            )
        if 'DBB' in other_features_set and 'no-DBB' in other_features_set:
            return resp_err(
                'SEARCH_INVALID_OTHER_FEATURES',
                '滚珠轴承筛选不能同时包含选中和反选 (DBB include/exclude cannot be combined)'
            )

        # 最大转速区间（默认 1-9999）
        max_speed_min_raw = (data.get('max_speed_min') or '1').strip()
        max_speed_max_raw = (data.get('max_speed_max') or '9999').strip()

        condition_id: int | None = None
        if not composite_mode:
            if raw_condition_id in (None, ''):
                return resp_err('SEARCH_MISSING_CONDITION', '请选择工况')
            try:
                condition_id = int(raw_condition_id)
            except (TypeError, ValueError):
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')
            if condition_id <= 0:
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')
            if condition_id not in SCORE_CONDITION_IDS:
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')
            cond_meta = condition_meta_cache.get_condition_meta(condition_id)
            if not cond_meta:
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')
            if SEARCH_CONDITION_IDS and condition_id not in SEARCH_CONDITION_IDS:
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')
        elif raw_condition_id not in (None, ''):
            try:
                condition_id = int(raw_condition_id)
            except (TypeError, ValueError):
                condition_id = None
            if condition_id is not None and condition_id not in SCORE_CONDITION_IDS:
                return resp_err('SEARCH_INVALID_CONDITION_ID', 'condition_id 非法')

        try:
            tmin = int(thickness_min); tmax = int(thickness_max)
        except ValueError:
            return resp_err('SEARCH_INVALID_THICKNESS_FORMAT', '厚度必须为整数')
        if tmin < 1 or tmax < 1 or tmin > 99 or tmin > tmax:
            return resp_err('SEARCH_INVALID_THICKNESS_RANGE', '厚度区间不合法 (1~99 且最小不大于最大)')

        # 验证价格
        try:
            pmin = int(price_min_raw); pmax = int(price_max_raw)
        except ValueError:
            return resp_err('SEARCH_INVALID_PRICE_FORMAT', '参考价格必须为整数')
        if pmin < 0 or pmax < 0 or pmin > 999 or pmax > 999 or pmin > pmax:
            return resp_err('SEARCH_INVALID_PRICE_RANGE', '参考价格区间不合法 (0~999 且最小不大于最大)')

        # 验证最大转速
        try:
            msmin = int(max_speed_min_raw); msmax = int(max_speed_max_raw)
        except ValueError:
            return resp_err('SEARCH_INVALID_MAXSPEED_FORMAT', '最大转速必须为正整数')
        if msmin < 1 or msmax < 1 or msmin > 9999 or msmax > 9999 or msmin > msmax:
            return resp_err('SEARCH_INVALID_MAXSPEED_RANGE', '最大转速区间不合法 (1~9999 且最小不大于最大)')

        if composite_mode:
            results = search_fans_composite(
                size_values=size_values or None,
                thickness_min=tmin, thickness_max=tmax,
                price_min=pmin, price_max=pmax,
                rgb_mask=rgb_mask or None,
                rgb_include_none=rgb_include_none,
                other_features=list(other_features_set) or None,
                color_mask=color_mask,
                max_speed_min=msmin, max_speed_max=msmax,
                limit=len(model_meta_cache.get_all_model_meta())
            )
            label = '测试工况：综合评分，排序依据：综合评分'
            searched_cid = None
        else:
            sort_value = None
            if sort_by not in ('none', 'condition_score'):
                if not sort_value_raw: return resp_err('SEARCH_MISSING_SORT_VALUE', '请输入限制值')
                try: sort_value = float(sort_value_raw)
                except ValueError: return resp_err('SEARCH_INVALID_SORT_VALUE', '限制值必须是数字')

            results = search_fans_by_condition_with_fit(
                condition_id=condition_id,
                sort_by=sort_by, sort_value=sort_value,
                size_values=size_values or None,
                thickness_min=tmin, thickness_max=tmax,
                price_min=pmin, price_max=pmax,
                rgb_mask=rgb_mask or None,
                rgb_include_none=rgb_include_none,
                other_features=list(other_features_set) or None,
                color_mask=color_mask,
                max_speed_min=msmin, max_speed_max=msmax,
                limit=len(model_meta_cache.get_all_model_meta()) if sort_by == 'condition_score' else 200
            )

            # Resolve condition name from ConditionMetaCache
            cond_name = None
            if condition_id:
                cond_meta_item = condition_meta_cache.get_condition_meta(int(condition_id))
                if cond_meta_item:
                    cond_name = cond_meta_item.get('condition_name_zh')

            cond_prefix = f'工况：{cond_name}，' if cond_name else ''

            if sort_by == 'rpm':
                label = f'{cond_prefix}排序依据：同转速风量（转速 ≤ {sort_value_raw} RPM，原始优先，无原始则拟合）'
            elif sort_by == 'noise':
                label = f'{cond_prefix}排序依据：同分贝风量（噪音 ≤ {sort_value_raw} dB，原始优先，无原始则拟合）'
            elif sort_by == 'condition_score':
                label = f'{cond_prefix}排序依据：工况评分'
            else:
                label = f'{cond_prefix}排序依据：全速风量'

            searched_cid = int(condition_id) if condition_id else None

        _enrich_search_results(results, searched_cid)

        scoring_system.queue_missing_score_visibility_sync_for_items(
            results,
            trigger_source='search_fans',
        )

        # Re-sort by condition_score when requested
        if not composite_mode and sort_by == 'condition_score':
            results.sort(
                key=lambda x: scoring_system.score_price_model_sort_key(
                    x.get('condition_score'),
                    x.get('reference_price'),
                    x.get('model_id', 0),
                )
            )
            results = results[:200]

        # Composite mode: sort by composite_score DESC
        if composite_mode:
            results.sort(
                key=lambda x: scoring_system.composite_score_sort_key(
                    x.get('composite_score'),
                    x.get('model_id', 0),
                    x.get('reference_price'),
                )
            )
            results = results[:200]

        return resp_ok({'search_results': results, 'condition_label': label})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', f'搜索异常: {e}', 500)

@app.get('/api/search_metadata')
def api_search_metadata():
    """
    Unified metadata endpoint for initializing search panels.
    All candidate options come from ModelMetaCache / ConditionMetaCache.
    """
    try:
        all_meta = model_meta_cache.get_all_model_meta()

        # Brands
        brand_map: dict = {}
        for meta in all_meta.values():
            bid = meta.get('brand_id')
            if bid is None:
                continue
            try:
                bid = int(bid)
            except (TypeError, ValueError):
                continue
            if bid not in brand_map:
                brand_map[bid] = {
                    'brand_id': bid,
                    'brand_name_zh': meta.get('brand_name_zh') or '',
                    'brand_name_en': meta.get('brand_name_en') or '',
                    'model_count': 0,
                }
            brand_map[bid]['model_count'] += 1
        brands = sorted(brand_map.values(), key=lambda x: (x.get('brand_name_zh') or '', x.get('brand_id') or 0))

        # Sizes (distinct, sorted numerically)
        size_set = set()
        for meta in all_meta.values():
            sz = meta.get('size')
            if sz is not None:
                try:
                    size_set.add(str(sz))
                except Exception:
                    pass
        def _sort_size_key(s):
            try: return (0, int(s))
            except (ValueError, TypeError): return (1, s)
        sizes = [{'value': s, 'label': s} for s in sorted(size_set, key=_sort_size_key)]
        thicknesses = sorted({int(meta['thickness']) for meta in all_meta.values()
                              if meta.get('thickness') is not None
                              and str(meta['thickness']).isdigit()
                              and 1 <= int(meta['thickness']) <= 50})

        # RGB mask options from fan_rgb_mask_type.
        # NOTE: available_models_info_view.rgb_names_zh/en should be assembled from this table:
        # rgb_flags=0 => "无/none"; rgb_flags>0 => GROUP_CONCAT matched rgb_mask>0 labels by bitwise AND.
        rgb_flags = []
        # Keep this fallback in sync with fan_rgb_mask_type canonical bit values.
        default_rgb_flags = [
            {'value': 0, 'label_zh': '无', 'label_en': 'none'},
            {'value': 1, 'label_zh': '扇叶', 'label_en': 'Blades'},
            {'value': 2, 'label_zh': '轴座', 'label_en': 'Hub'},
            {'value': 4, 'label_zh': '边框', 'label_en': 'Frame'},
        ]
        try:
            try:
                rgb_rows = fetch_all("""
                    SELECT rgb_mask AS value, rgb_name_zh AS label_zh, rgb_name_en AS label_en
                    FROM fan_rgb_mask_type
                    WHERE (is_valid = 1 OR is_valid IS NULL)
                    ORDER BY sort_order, rgb_mask
                """)
            except Exception:
                rgb_rows = fetch_all("""
                    SELECT rgb_mask AS value, rgb_name_zh AS label_zh, rgb_name_en AS label_en
                    FROM fan_rgb_mask_type
                    ORDER BY rgb_mask
                """)
            seen_mask = set()
            for row in rgb_rows:
                try:
                    mask = int(row.get('value'))
                except (TypeError, ValueError, AttributeError):
                    continue
                if mask < 0 or mask in seen_mask:
                    continue
                seen_mask.add(mask)
                rgb_flags.append({
                    'value': mask,
                    'label_zh': row.get('label_zh') or '',
                    'label_en': row.get('label_en') or '',
                })
        except Exception:
            app.logger.warning('failed to load fan_rgb_mask_type, fallback to default rgb_flags options', exc_info=True)
        if not rgb_flags:
            rgb_flags = default_rgb_flags
        rgb_flags.sort(key=lambda x: x.get('value') or 0)
        # Temporary backward-compatible alias for old clients.
        rgb_types = [{
            'rgb_type_id': it['value'],
            'rgb_type_name_zh': it['label_zh'],
            'rgb_type_name_en': it['label_en'],
            'model_count': 0,
        } for it in rgb_flags]

        # Speed switch types
        ss_map: dict = {}
        for meta in all_meta.values():
            ss_id = meta.get('speed_switch_type_id')
            if ss_id is None:
                continue
            try:
                ss_id = int(ss_id)
            except (TypeError, ValueError):
                continue
            if ss_id not in ss_map:
                ss_map[ss_id] = {
                    'speed_switch_type_id': ss_id,
                    'speed_switch_type_name_zh': meta.get('speed_switch_type_name_zh') or '',
                    'speed_switch_type_name_en': meta.get('speed_switch_type_name_en') or '',
                    'model_count': 0,
                }
            ss_map[ss_id]['model_count'] += 1
        speed_switch_types = sorted(ss_map.values(), key=lambda x: x.get('speed_switch_type_id') or 0)

        # Chain types
        ct_map: dict = {}
        for meta in all_meta.values():
            ct_id = meta.get('chain_type_id')
            if ct_id is None:
                continue
            try:
                ct_id = int(ct_id)
            except (TypeError, ValueError):
                continue
            if ct_id not in ct_map:
                ct_map[ct_id] = {
                    'chain_type_id': ct_id,
                    'chain_type_name_zh': meta.get('chain_type_name_zh') or '',
                    'chain_type_name_en': meta.get('chain_type_name_en') or '',
                    'model_count': 0,
                }
            ct_map[ct_id]['model_count'] += 1
        chain_types = sorted(ct_map.values(), key=lambda x: x.get('chain_type_id') or 0)

        # Advanced-search condition order/filter is backend-owned via SEARCH_CONDITION_IDS.
        # Frontend only pins the composite option above this ordered backend payload.
        conditions = []
        if SEARCH_CONDITION_IDS:
            cond_meta_map = condition_meta_cache.get_many_condition_meta(SEARCH_CONDITION_IDS)
            for condition_id in SEARCH_CONDITION_IDS:
                cond = cond_meta_map.get(condition_id)
                if not cond:
                    app.logger.warning(
                        'SEARCH_CONDITION_IDS contains unknown condition_id=%s; skipping advanced-search option',
                        condition_id,
                    )
                    continue
                conditions.append(_serialize_condition_item(cond))
        else:
            conditions = [
                _serialize_condition_item(cond)
                for cond in condition_meta_cache.get_all_conditions()
            ]

        # Color flags: backend constants
        color_flags = [
            {'value': 1, 'label_zh': '黑', 'label_en': 'Black'},
            {'value': 2, 'label_zh': '白', 'label_en': 'White'},
            {'value': 4, 'label_zh': '猫头鹰', 'label_en': 'Noctua'},
            #{'value': 8, 'label_zh': '银', 'label_en': 'Silver'},
            {'value': 128, 'label_zh': '其它', 'label_en': 'Other'},
        ]

        other_features = [
            {'key': 'reverse_opt', 'label_zh': '可选反叶', 'label_en': 'Reverse blade option'},
            {'key': 'speed_switch', 'label_zh': '转速切换', 'label_en': 'Speed switch'},
            {'key': 'stop_pwm', 'label_zh': '支持停转', 'label_en': 'Stop support'},
            {'key': 'chain', 'label_zh': '积木拼接', 'label_en': 'Daisy chain'},
            {
                'key': 'DBB',
                'exclude_key': 'no-DBB',
                'label_zh': '滚珠轴承',
                'exclude_label_zh': '非滚珠轴承',
                'label_en': 'Dual ball bearing',
                'exclude_label_en': 'Not dual ball bearing',
            },
            {'key': 'low_whistle', 'label_zh': '低进气啸叫', 'label_en': 'Low intake whistle'},
            {'key': 'medium_whistle', 'label_zh': '排除高啸叫', 'label_en': 'Exclude high whistle'},
        ]

        # Ranges from cache data
        thickness_vals = [int(m.get('thickness') or 0) for m in all_meta.values() if m.get('thickness') is not None]
        price_vals = [float(m.get('reference_price') or 0) for m in all_meta.values() if m.get('reference_price') is not None]
        speed_vals = [int(m.get('max_speed') or 0) for m in all_meta.values() if m.get('max_speed') is not None]
        ranges = {
            'thickness': {
                'min': min(thickness_vals, default=1),
                'max': max(thickness_vals, default=99),
                'default_min': 1,
                'default_max': 50,
            },
            'price': {
                'min': 0,
                'max': 999,
                'default_min': 0,
                'default_max': 999,
            },
            'max_speed': {
                'min': min(speed_vals, default=1),
                'max': max(speed_vals, default=9999),
                'default_min': 1,
                'default_max': 9999,
            },
        }

        return resp_ok({
            'brands': brands,
            'conditions': conditions,
            'sizes': sizes,
            'thicknesses': thicknesses,
            'rgb_flags': rgb_flags,
            'rgb_types': rgb_types,
            'speed_switch_types': speed_switch_types,
            'chain_types': chain_types,
            'color_flags': color_flags,
            'other_features': other_features,
            'ranges': ranges,
        })
    except Exception as e:
        app.logger.exception(e); return resp_err('INTERNAL_ERROR', str(e), 500)

@app.get('/api/models_by_brand')
def api_models_by_brand():
    try:
        bid = int(request.args.get('brand_id') or '0')
        if not bid: return resp_err('BAD_REQUEST', 'brand_id 缺失或非法')
        # Use ModelMetaCache instead of querying available_models_info_view
        all_meta = model_meta_cache.get_all_model_meta()
        items = []
        for mid, meta in sorted(all_meta.items(), key=lambda kv: (kv[1].get('model_name_zh') or kv[1].get('model_name_en') or '', kv[0])):
            try:
                if int(meta.get('brand_id') or 0) != bid:
                    continue
            except (TypeError, ValueError):
                continue
            item = {
                'model_id': mid,
                'model_name_zh': meta.get('model_name_zh') or '',
                'model_name_en': meta.get('model_name_en') or '',
                'brand_id': meta.get('brand_id'),
                'size': meta.get('size'),
                'thickness': meta.get('thickness'),
                'max_speed': meta.get('max_speed'),
                'rgb_flags': meta.get('rgb_flags'),
                'rgb_names_zh': meta.get('rgb_names_zh') or '',
                'rgb_names_en': meta.get('rgb_names_en') or '',
                'whistle_value': meta.get('whistle_value'),
                'whistle_baseline_condition_id': meta.get('whistle_baseline_condition_id'),
                'whistle_points': [dict(point) for point in (meta.get('whistle_points') or [])],
                'whistle_data_missing': bool(meta.get('whistle_data_missing')),
            }
            cache_entry = _get_canonical_model_score(mid)
            if cache_entry:
                item['radar'] = {
                    'conditions': cache_entry['conditions'],
                    'composite_score': cache_entry.get('composite_score'),
                    'updated_at': cache_entry['updated_at'],
                }
            else:
                item['radar'] = None
            items.append(item)
        return resp_ok({'items': items})
    except Exception as e:
        app.logger.exception(e); return resp_err('INTERNAL_ERROR', str(e), 500)

@app.get('/api/model_suggest')
def api_model_suggest():
    """Structured model keyword search backed by ModelMetaCache."""
    try:
        q = (request.args.get('q') or '').strip()
        if len(q) < 2:
            return resp_ok({'items': []})
        q_lower = q.lower()
        all_meta = model_meta_cache.get_all_model_meta()
        matched = []
        for mid, meta in all_meta.items():
            model_name_zh = (meta.get('model_name_zh') or '').lower()
            model_name_en = (meta.get('model_name_en') or '').lower()
            brand_zh = (meta.get('brand_name_zh') or '').lower()
            brand_en = (meta.get('brand_name_en') or '').lower()
            if q_lower in model_name_zh or q_lower in model_name_en or q_lower in brand_zh or q_lower in brand_en:
                matched.append({
                    'model_id': mid,
                    'brand_id': meta.get('brand_id'),
                    'brand_name_zh': meta.get('brand_name_zh') or '',
                    'brand_name_en': meta.get('brand_name_en') or '',
                    'model_name_zh': meta.get('model_name_zh') or '',
                    'model_name_en': meta.get('model_name_en') or '',
                    'size': meta.get('size'),
                    'thickness': meta.get('thickness'),
                    'rgb_flags': meta.get('rgb_flags'),
                    'rgb_names_zh': meta.get('rgb_names_zh') or '',
                    'rgb_names_en': meta.get('rgb_names_en') or '',
                })
        matched.sort(key=lambda x: (x.get('brand_name_zh') or '', x.get('model_name_zh') or x.get('model_name_en') or ''))
        return resp_ok({'items': matched[:20]})
    except Exception as e:
        app.logger.exception(e); return resp_err('INTERNAL_ERROR', str(e), 500)

@app.get('/api/conditions_by_model')
def api_conditions_by_model():
    try:
        mid = int(request.args.get('model_id') or '0')
        if not mid: return resp_err('BAD_REQUEST', 'model_id 缺失或非法')
        cond_ids = sorted(_fetch_condition_ids_for_models([mid]).get(mid) or [])
        cond_meta_map = condition_meta_cache.get_many_condition_meta(cond_ids)
        # Attach model scores from in-memory cache (soft/hard TTL, no DB table dependency)
        cache_entry = _get_canonical_model_score(mid)
        scores: Dict[int, dict] = cache_entry['conditions'] if cache_entry else {}
        items = []
        for cid, meta in sorted(
            cond_meta_map.items(),
            key=lambda item: ((item[1].get('condition_name_zh') or ''), item[0])
        ):
            item = _serialize_condition_item(meta)
            sc = scores.get(cid)
            item['score_total'] = sc['score_total'] if sc else None
            items.append(item)
        return resp_ok({'items': items})
    except Exception as e:
        app.logger.exception(e); return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# =========================================
# Model-level metadata batch endpoint
# =========================================
@app.get('/api/model_meta')
def api_model_meta():
    """
    Batch endpoint: GET /api/model_meta?model_ids=1,2,3

    Returns model-level metadata (brand, model name, price, max_speed, size,
    thickness, rgb_flags/names_zh/names_en, bearing_type_zh/en, review_zh/review_en,
    purchase_links) for the requested model_ids.
    Used by the frontend to populate the persistent model-metadata cache so
    Browsing History cards can display correct header information.

    Response shape:
      {
        "models": {
          "<model_id>": {
            "brand": "...", "model": "...",
            "reference_price": <float|null>,
            "max_speed": <int|null>,
            "size": "...", "thickness": "...",
            "rgb_flags": <int|null>,
            "rgb_names_zh": "...", "rgb_names_en": "...",
            "review_zh": "...", "review_en": "...",
            "purchase_links": [{"id": 1, "platform_code": "jd", ...}]
          }, ...
        }
      }
    """
    try:
        raw = request.args.get('model_ids', '')
        model_ids: List[int] = []
        for part in raw.split(','):
            part = part.strip()
            if part:
                try:
                    model_ids.append(int(part))
                except ValueError:
                    pass
        if not model_ids:
            return resp_ok({'models': {}})
        rows = model_meta_cache.get_many_model_meta(model_ids)
        models_out = {}
        for mid, meta in rows.items():
            models_out[str(mid)] = _serialize_model_meta_payload(meta, include_extended=True)
        return resp_ok({'models': models_out})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# Validate model IDs against current backend data
# =========================================
@app.get('/api/validate_models')
def api_validate_models():
    """
    Validate model IDs against the current backend data.
    Returns valid models with fresh metadata (including review_zh/review_en) and a list of invalid (unavailable) IDs.

    GET /api/validate_models?model_ids=1,2,3

    Response shape:
      {
        "valid": {
          "<model_id>": {
            "brand": "...", "model": "...",
            "reference_price": <float|null>,
            "max_speed": <int|null>,
            "size": "...", "thickness": "...",
            "rgb_flags": <int|null>,
            "rgb_names_zh": "...", "rgb_names_en": "...",
            "review_zh": "...", "review_en": "..."
          }, ...
        },
        "invalid": [<model_id>, ...]
      }
    """
    try:
        raw = request.args.get('model_ids', '')
        model_ids: List[int] = []
        for part in raw.split(','):
            part = part.strip()
            if part:
                try:
                    model_ids.append(int(part))
                except ValueError:
                    pass
        if not model_ids:
            return resp_ok({'valid': {}, 'invalid': []})
        rows = model_meta_cache.get_many_model_meta(model_ids)
        valid_set: set = set()
        valid_out: dict = {}
        for mid, meta in rows.items():
            valid_set.add(mid)
            valid_out[str(mid)] = _serialize_model_meta_payload(meta)
        invalid = [mid for mid in model_ids if mid not in valid_set]
        return resp_ok({'valid': valid_out, 'invalid': invalid})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# Batch radar metrics API
# =========================================
@app.get('/api/radar_metrics')
def api_radar_metrics():
    """
    Batch endpoint: GET /api/radar_metrics?model_ids=1,2,3

    Returns model-score metrics for multiple model_ids in one call.
    Uses the in-memory model-score cache
    with soft/hard TTL logic.

    Response shape:
      {
        "models": {
          "<model_id>": {
            "conditions": { "<cid>": {"score_total": 0, "curve_raw_score": 0.0, "curve_valid_points": 0} },
            "updated_at": "<ISO-8601>"
          }, ...
        },
        "soft_refreshed": [<model_id>, ...],
        "hard_refreshed": [<model_id>, ...]
      }
    """
    try:
        raw = request.args.get('model_ids', '')
        model_ids: List[int] = []
        for part in raw.split(','):
            part = part.strip()
            if part:
                try:
                    model_ids.append(int(part))
                except ValueError:
                    pass
        if not model_ids:
            return resp_err('BAD_REQUEST', 'model_ids required (comma-separated integers)')

        models_out: dict = {}
        soft_refreshed: List[int] = []
        hard_refreshed: List[int] = []
        visible_displayable_model_ids: set[int] = set()
        if model_ids:
            visible_model_meta = model_meta_cache.get_many_model_meta(model_ids)
            for mid, meta in visible_model_meta.items():
                brand = str(meta.get('brand_name_zh') or '').strip()
                model = str(meta.get('model_name_zh') or meta.get('model_name_en') or '').strip()
                if brand or model:
                    visible_displayable_model_ids.add(mid)

        now = time.time()
        for model_id in model_ids:
            entry = _get_canonical_model_score(model_id)

            if entry is not None:
                age = now - entry['cached_at']
                if age < MODEL_SCORE_CACHE_SOFT_TTL_SEC:
                    # Fresh: return as-is
                    pass
                elif age < MODEL_SCORE_CACHE_HARD_TTL_SEC:
                    # Soft-expired: return stale + trigger async refresh
                    soft_refreshed.append(model_id)
                    _trigger_model_score_soft_refresh(model_id)
                else:
                    # Hard-expired: synchronous recompute
                    hard_refreshed.append(model_id)
                    _sync_compute_and_cache(model_id)
                    entry = _get_canonical_model_score(model_id)
                if entry:
                    models_out[str(model_id)] = {
                        'conditions': entry['conditions'],
                        'composite_score': entry.get('composite_score'),
                        'updated_at': entry['updated_at'],
                    }
                else:
                    if model_id in visible_displayable_model_ids:
                        scoring_system.queue_visibility_sync_hint(
                            model_id,
                            trigger_source='radar_metrics:cache_miss',
                        )
                    else:
                        app.logger.info(
                            "Skipping radar_metrics visibility-sync hint for model_id=%s: "
                            "model is not currently visible/displayable.",
                            model_id,
                        )
            else:
                # Missing: synchronous compute
                hard_refreshed.append(model_id)
                _sync_compute_and_cache(model_id)
                entry = _get_canonical_model_score(model_id)
                if entry:
                    models_out[str(model_id)] = {
                        'conditions': entry['conditions'],
                        'composite_score': entry.get('composite_score'),
                        'updated_at': entry['updated_at'],
                    }
                else:
                    if model_id in visible_displayable_model_ids:
                        scoring_system.queue_visibility_sync_hint(
                            model_id,
                            trigger_source='radar_metrics:missing_after_sync',
                        )
                    else:
                        app.logger.info(
                            "Skipping radar_metrics visibility-sync hint for model_id=%s: "
                            "model remained unavailable after sync recompute and "
                            "has not been verified as visible/displayable.",
                            model_id,
                        )

        return resp_ok({
            'models': models_out,
            'soft_refreshed': soft_refreshed,
            'hard_refreshed': hard_refreshed,
        })
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# Internal: warm score cache (called by admin after data import)
# =========================================
@app.post('/api/internal/warm_scores')
def api_internal_warm_scores():
    """
    Internal endpoint to rebuild PCHIP and warm the model-score cache for a
    (model_id, condition_id) pair after admin data import.
    Runs the work in a background thread so the response is instant.
    """
    try:
        auth_err = _require_internal_warmup_token()
        if auth_err is not None:
            return auth_err
        data = request.get_json(force=True, silent=True) or {}
        model_id = int(data.get('model_id') or 0)
        condition_id = int(data.get('condition_id') or 0)
        if not model_id or not condition_id:
            return resp_err('BAD_REQUEST', 'model_id and condition_id required')

        def _warm():
            try:
                cache_event_handlers.warm_scores(model_id, condition_id, rebuild_pchip=True)
            except Exception as e:
                app.logger.warning('[warm_scores] model_score recompute failed (%s,%s): %s', model_id, condition_id, e)

        threading.Thread(target=_warm, daemon=True).start()
        return resp_ok({'queued': True})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


@app.post('/api/internal/refresh_scoring_visibility')
def api_internal_refresh_scoring_visibility():
    """Refresh scoring caches affected by model visibility transitions.

    Steps:
      1. Immediately invalidate ModelMetaCache so that subsequent reads
         (search, suggest, validate_models, etc.) see the new visibility.
      2. Reload ModelMetaCache with a forced refresh.
      3. Rebuild scoring / ranking caches via refresh_visibility_scoring_caches().
    """
    try:
        auth_err = _require_internal_warmup_token()
        if auth_err is not None:
            return auth_err
        data = request.get_json(force=True, silent=True) or {}
        model_id = int(data.get('model_id') or 0)
        old_is_valid = data.get('old_is_valid')
        new_is_valid = data.get('new_is_valid')
        old_visibility_scope = data.get('old_visibility_scope')
        new_visibility_scope = data.get('new_visibility_scope')
        wait_for_completion = str(data.get('wait_for_completion', '')).strip().lower() in ('1', 'true', 'yes', 'on')

        def _refresh():
            try:
                cache_event_handlers.refresh_scoring_visibility(
                    model_id,
                    old_is_valid,
                    new_is_valid,
                    old_visibility_scope,
                    new_visibility_scope,
                )
            except Exception as e:
                app.logger.warning(
                    '[refresh_scoring_visibility] refresh failed for model_id=%s (%s -> %s): %s',
                    model_id or 'unknown',
                    old_is_valid,
                    new_is_valid,
                    e,
                )

        if wait_for_completion:
            _refresh()
            return resp_ok({'queued': False, 'refreshed': True})

        threading.Thread(target=_refresh, daemon=True, name='visibility-refresh').start()
        return resp_ok({'queued': True, 'refreshed': False})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# Internal: full cache warm-up (for post-deploy multi-worker startup)
# =========================================
@app.post('/api/internal/warmup')
def api_internal_warmup():
    """
    Internal endpoint to proactively warm all critical caches after deployment.

    Triggers in a background thread:
      1. rankings_v2 for canonical scoring profile
      2. model-score cache flush to shared disk

    Intended for use in deployment scripts / Gunicorn post-start hooks to
    reduce the cold-start window where multi-worker environments return
    incomplete heat data or empty radar charts.

    Example usage (run once after systemctl start fancoolweb):

        curl -s -X POST http://localhost:5000/api/internal/warmup

    Returns immediately; actual warm-up runs in the background.
    Concurrent requests are coalesced: if a warm-up is already in progress
    the new request is acknowledged but no additional thread is spawned.

    Security: if the env var INTERNAL_WARMUP_TOKEN is set, callers must
    supply it in the ``X-Warmup-Token`` request header.  Without the env
    var the endpoint is unprotected — only deploy behind a firewall or
    restrict with Nginx/systemd socket activation to loopback.
    """
    try:
        auth_err = _require_internal_warmup_token()
        if auth_err is not None:
            return auth_err
        _warmup_rankings_async()
        return resp_ok({'status': 'warming_up'})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# =========================================
# Score rule explanation (read-only public API)
# =========================================


@app.get('/api/score_rule_explain')
def api_score_rule_explain():
    """Return a concise explanation of the current scoring algorithm."""
    try:
        lower_min_count = int(BASELINE_VALID_LOWER_MIN_COUNT)
        lower_min_ratio = float(BASELINE_VALID_LOWER_MIN_RATIO)
        upper_min_count = int(BASELINE_VALID_UPPER_MIN_COUNT)
        upper_min_ratio = float(BASELINE_VALID_UPPER_MIN_RATIO)
        baseline_step = float(BASELINE_DB_STEP)
        airflow_samples = int(RAW_SCORE_AIRFLOW_SAMPLE_COUNT)
        adaptive_weights = bool(RAW_SCORE_ADAPTIVE_WEIGHTS)
        cid_list: list[int] = []
        for cid in _RADAR_CIDS:
            try:
                c = int(cid)
            except Exception:
                continue
            if c > 0 and c not in cid_list:
                cid_list.append(c)
        weight_pct_map = {
            int(e.get('condition_id')): float(e.get('weight_pct') or 0.0)
            for e in _build_condition_weights(cid_list)
            if e.get('condition_id') is not None
        }

        cid_name_map: dict[int, dict[str, str]] = {}
        if cid_list:
            placeholders = ','.join(f':c{i}' for i in range(len(cid_list)))
            params = {f'c{i}': cid for i, cid in enumerate(cid_list)}
            rows = fetch_all(
                f"SELECT condition_id, condition_name_zh, condition_name_en FROM working_condition "
                f"WHERE is_valid=1 AND condition_id IN ({placeholders})",
                params
            )
            for r in rows:
                try:
                    row_cid = int(r['condition_id'])
                except Exception:
                    continue
                cid_name_map[row_cid] = {
                    'zh': (r.get('condition_name_zh') or '').strip(),
                    'en': (r.get('condition_name_en') or '').strip(),
                }

        composite_weights = []
        ordered_cids = [cid for cid in COMPOSITE_WEIGHT_ORDER if cid in cid_list]
        ordered_cids.extend(cid for cid in cid_list if cid not in ordered_cids)
        for cid in ordered_cids:
            composite_weights.append({
                'condition_id': cid,
                'condition_name_zh': (cid_name_map.get(cid) or {}).get('zh') or f'工况 {cid}',
                'condition_name_en': (cid_name_map.get(cid) or {}).get('en') or f'Condition {cid}',
                'weight': float(COMPOSITE_WEIGHTS.get(cid, 1.0)),
                'weight_pct': float(weight_pct_map.get(cid, 0.0)),
            })

        # Build human-readable threshold descriptions.
        lower_desc = (
            f'max({lower_min_count} 条, {lower_min_ratio * 100:g}% × 该工况基准池曲线数)'
        )
        lower_desc_en = (
            f'max({lower_min_count} curves, {lower_min_ratio * 100:g}% × baseline-pool curves in the condition)'
        )
        upper_desc = (
            f'max({upper_min_count} 条, {upper_min_ratio * 100:g}% × 该工况基准池曲线数)'
        )
        upper_desc_en = (
            f'max({upper_min_count} curves, {upper_min_ratio * 100:g}% × baseline-pool curves in the condition)'
        )
        weighting_desc = (
            '启用自适应权重：每个采样点权重 = 该点的基准池曲线覆盖比例（覆盖该点的基准池曲线数 / 该工况基准池曲线数），'
            '原始分为各点「风量比 × 覆盖权重」的加权均值。'
            if adaptive_weights else
            '等权重均值：有效采样点的风量比做简单算术平均。'
        )

        return resp_ok({
            'items': [
                {
                    'title': '1) 工况基线：群体中位数拟合',
                    'title_en': '1) Condition baseline: cohort median fit',
                    'content': (
                        f'每个工况仅使用未标记「排除评分基准」型号的噪音-风量PCHIP曲线，按统一 dB 网格（步长 {baseline_step:g} dB）'
                        f'采样，取各点群体中位数风量，再对最长连续有效区段用指数回归拟合基线（airflow = exp(intercept + slope × dB)）。'
                    ),
                    'content_en': (
                        f'For each condition, only models not excluded from the scoring baseline are sampled on a shared dB grid '
                        f'(step {baseline_step:g} dB) within the overlap of their noise-to-airflow PCHIP curves. '
                        f'The cohort median airflow at each point is taken, then the longest continuous valid segment '
                        f'is fit with an exponential baseline regression (airflow = exp(intercept + slope × dB)).'
                    ),
                },
                {
                    'title': '2) 有效评分区间',
                    'title_en': '2) Valid scoring interval',
                    'content': (
                        f'• 下界：区段中首个覆盖数 ≥ {lower_desc} 的 dB 点；\n'
                        f'• 上界：区段中最后一个覆盖数 ≥ {upper_desc} 的 dB 点。\n'
                        f'单个风扇参与评分的实际区间为「工况有效区间 ∩ 该风扇自身覆盖区间」。'
                    ),
                    'content_en': (
                        f'• Lower bound: the first dB point in the segment whose coverage is ≥ {lower_desc_en};\n'
                        f'• Upper bound: the last dB point in the segment whose coverage is ≥ {upper_desc_en}.\n'
                        f'Each fan is scored only on the intersection of the condition-wide valid interval and the fan’s own coverage interval.'
                    ),
                },
                {
                    'title': f'3) 等风量间隔采样',
                    'title_en': '3) Equal-airflow sampling',
                    'content': (
                        f'基线为单调指数函数，可解析求逆。'
                        f'在有效区间对应的风量范围内取等间距风量值，'
                        f'再经逆变换映射回 dB 轴，作为所有型号共享的采样网格。'
                        f'每个型号在该共享 dB 网格与自身覆盖区间的交集上采样并计算风量比（型号风量 / 基线风量）。'
                    ),
                    'content_en': (
                        'Because the baseline is a monotonic exponential function, it can be analytically inverted. '
                        'Evenly spaced airflow samples are taken across the valid airflow range, then mapped back onto the dB axis through the inverse transform to form a shared sampling grid. '
                        'Each model is sampled on the overlap between that shared dB grid and its own coverage interval, and its airflow ratio is computed as model airflow / baseline airflow.'
                    ),
                },
                {
                    'title': '4) 原始分聚合',
                    'title_en': '4) Raw-score aggregation',
                    'content': weighting_desc,
                    'content_en': (
                        'Adaptive weighting enabled: each sample-point weight equals its curve coverage ratio '
                        '(number of baseline-pool curves covering that point / total baseline-pool curves in the condition), and the raw score is the weighted mean of airflow ratio × coverage weight.'
                        if adaptive_weights else
                        'Equal weighting: the airflow ratios of all valid sample points are averaged arithmetically.'
                    ),
                },
                {
                    'title': '5) ratio-to-best 归一化',
                    'title_en': '5) Ratio-to-best normalization',
                    'content': '工况内以「未标记排除评分基准的型号中最高原始分」为分母做比值归一化，该基准对应 100 分。被排除型号仍使用同一基准评分，表现更强时工况分和综合分均可超过 100；无有效基准或无采样交集时不评分。',
                    'content_en': 'Within each condition, the highest raw score among baseline-eligible models defines 100 points. Excluded models are still scored against that same baseline; condition and composite scores may exceed 100. No score is assigned without a valid baseline or overlapping samples.',
                },
                {
                    'title': '6) 综合评分计算',
                    'title_en': '6) Composite score calculation',
                    'content': '综合评分由各工况评分加权平均得出（权重=0 的工况不参与综合评分）；同分值按参考价格升序排列；若参考价格也相同，则按后台 model_id 降序排列。',
                    'content_en': 'The composite score is the weighted average of condition scores (conditions with weight 0 are excluded). Ties are ordered by lower reference price first; if the reference price also ties, backend model_id descending is used.',
                },
            ],
            'composite_weighting': {
                'title': '各工况权重',
                'title_en': 'Condition weights',
                'content': '各工况在综合评分中权重见下表：',
                'content_en': 'The table below shows each condition’s weight in the composite score:',
                'conditions': composite_weights,
            },
            'effective_thresholds': {
                'valid_interval_lower_min_count': lower_min_count,
                'valid_interval_lower_min_ratio': lower_min_ratio,
                'valid_interval_upper_min_count': upper_min_count,
                'valid_interval_upper_min_ratio': upper_min_ratio,
                'baseline_db_step': baseline_step,
                'raw_score_airflow_sample_count': airflow_samples,
                'raw_score_adaptive_weights': adaptive_weights,
            },
        })
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)

# =========================================
# Query Count (去除顶层旧兼容字段)
# =========================================
@app.route('/api/query_count')
def get_query_count():
    return resp_ok({'count': query_count_cache})


def _read_query_count_cache():
    """Read query count from shared file cache.

    Returns the cached count (int) if the file exists and is within TTL,
    or None if stale, missing, or corrupt.
    """
    try:
        with open(_QUERY_COUNT_CACHE_PATH, 'r', encoding='utf-8') as f:
            data = json.load(f)
        written_at = float(data.get('written_at') or 0)
        if (time.time() - written_at) <= _QUERY_COUNT_TTL:
            return int(data.get('count') or 0)
    except Exception:
        pass
    return None


def _write_query_count_cache(count: int) -> None:
    """Atomically write query count to the shared file cache."""
    try:
        d = tempfile.gettempdir()
        fd, tmp = tempfile.mkstemp(prefix='_tmp_qcc_', suffix='.json', dir=d)
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as f:
                json.dump({'count': count, 'written_at': time.time()}, f)
            os.replace(tmp, _QUERY_COUNT_CACHE_PATH)
        finally:
            try:
                os.remove(tmp)
            except OSError:
                pass
    except Exception as e:
        app.logger.warning("写入查询次数共享缓存失败: %s", e)


def update_query_count():
    """Background thread: keep query_count_cache up to date.

    Cross-process design (multi-worker Gunicorn):
    - Each worker runs this thread, but only one worker per refresh window
      executes the expensive COUNT queries.
    - Workers first check the shared file cache; if it is fresh (< TTL),
      they update their in-memory value from the file and skip the DB.
    - If the cache is stale, they race for a cross-process file lock.
      The winner executes the two COUNT queries, writes the shared cache
      atomically, and updates its own in-memory value.
      Losers skip the DB and either read the (now-fresh) cache or retain
      their existing in-memory value — neither outcome affects the page.
    """
    global query_count_cache
    import random as _rand
    # Stagger startup so workers don't all check the cache simultaneously.
    time.sleep(_rand.uniform(0, 30))
    while True:
        try:
            # Fast path: shared cache is fresh — use it without touching DB.
            cached = _read_query_count_cache()
            if cached is not None:
                query_count_cache = cached
                time.sleep(_rand.uniform(55, 65))
                continue

            # Slow path: cache is stale — try to become the refreshing worker.
            with startup_lock(_QUERY_COUNT_LOCK_PATH) as acquired:
                if acquired:
                    # Double-check: another worker may have refreshed while we waited.
                    cached = _read_query_count_cache()
                    if cached is not None:
                        query_count_cache = cached
                    else:
                        result = fetch_all(
                            "SELECT COUNT(DISTINCT batch_id) AS c FROM user_query_logs"
                            " WHERE effect_type = 'enter' AND event_type <> 'restore'"
                        )
                        query_count = result[0]['c'] if result else 0
                        radar_result = fetch_all(
                            "SELECT COUNT(1) AS radar_add FROM user_radar_logs"
                            " WHERE effect_type = 'enter' AND event_type <> 'restore'"
                        )
                        radar_add = radar_result[0]['radar_add'] if radar_result else 0
                        new_count = query_count + radar_add
                        query_count_cache = new_count
                        _write_query_count_cache(new_count)
                else:
                    # Another worker is refreshing; try to read the cache it just wrote,
                    # or retain the existing in-memory value.
                    cached = _read_query_count_cache()
                    if cached is not None:
                        query_count_cache = cached
        except Exception as e:
            app.logger.warning("更新查询次数失败: %s", e)
        time.sleep(_rand.uniform(55, 65))


threading.Thread(target=update_query_count, daemon=True).start()



# =========================================
# Theme & Config (去除 extra)
# =========================================
@app.route('/api/theme', methods=['POST'])
def api_theme():
    data = request.get_json(force=True, silent=True) or {}
    theme = data.get('theme', 'light')
    session['theme'] = theme
    session.modified = True
    return resp_ok({'theme': theme})


@app.route('/api/config')
def api_config():
    cfg = {
        'click_cooldown_ms': CLICK_COOLDOWN_SECONDS * 1000,
        'recent_likes_limit': RECENT_LIKES_LIMIT,
        'spectrum_dock_enabled': SPECTRUM_DOCK_ENABLED,
        'play_audio_enabled': PLAY_AUDIO_ENABLED,
        'multi_lang_enabled': MULTI_LANG_ENABLED,
        # Canonical radar condition ID order: CCW from UL (UL→L→LL→LR→R→UR for 6 slots).
        # Driven by SCORE_CONDITION_IDS env var; matches the frontend label layout.
        'radar_cids': list(_RADAR_CIDS),
        # Condition display order for list/filter/read flows; independent from radar visual slots.
        'condition_display_order': list(CONDITION_DISPLAY_ORDER),
        'search_condition_ids': list(SEARCH_CONDITION_IDS),
    }
    return resp_ok(cfg)

@app.route('/source-info')
def source_info():
    return render_template('source-info.html', multi_lang_enabled=MULTI_LANG_ENABLED)

@app.route('/legal')
def legal():
    return render_template(
        'legal.html',
        multi_lang_enabled=MULTI_LANG_ENABLED,
        current_year=datetime.now().year,
        update_date='2025-10-08'
    )

_FAN_GAME_WORKER_SCRIPTS = (
    'fan-blade-geometry.js', 'fan-game-equipment.js', 'fan-game-demo-catalog.js',
    'fan-physics-v2-shared.js', 'fan-physics-v2-lite.js', 'fan-aerodynamics.js', 'fan-damage-v2.js',
    'fan-equipment-v2.js', 'fan-game-v2-config.js', 'fan-game-v2-core.js', 'fan-game-v2-worker.js',
)


def _fan_game_worker_url():
    if fan_game.physics_engine() == 'physx':
        return _physics_asset_url_fn('physxWorker.js')
    # The Worker is loaded outside the bundle, so version it by its newest script.
    js_dir = os.path.join(app.static_folder, 'js')
    version = max(int(os.path.getmtime(os.path.join(js_dir, name))) for name in _FAN_GAME_WORKER_SCRIPTS)
    return url_for('static', filename='js/fan-game-v2-worker.js', v=version)


@app.get('/fan-challenge')
def fan_challenge():
    if not app.config['FAN_GAME_ENABLED']:
        abort(404)
    uid = user_activity.get_or_create_user_identifier()
    debug_enabled = False
    if request.args.get('debug') == '1':
        debug_enabled = access_control.evaluate_uid_access(
            fetch_all, uid, service='app', require_uid=True, require_password=False,
        ).allowed
    response = make_response(render_template(
        'fan_challenge.html',
        multi_lang_enabled=MULTI_LANG_ENABLED,
        fan_game_debug=debug_enabled,
        fan_game_engine=fan_game.physics_engine(),
        fan_game_worker_url=_fan_game_worker_url(),
    ))
    response.headers['Cache-Control'] = 'no-store'
    return response

# =========================================
# Index
# =========================================
@app.route('/')
def index():
    # v2 rankings data (model-centric, with heat_score + composite_score)
    try:
        rankings_v2 = get_rankings_v2()
    except Exception:
        rankings_v2 = {'heat_board': [], 'performance_board': []}

    html_content = render_template(
        'fancoolindex.html',
        rankings_v2=rankings_v2,
        multi_lang_enabled=MULTI_LANG_ENABLED,
        fan_game_enabled=app.config['FAN_GAME_ENABLED'],
        current_year=datetime.now().year,
        radar_cids=list(_RADAR_CIDS),
        condition_display_order=list(CONDITION_DISPLAY_ORDER),
        search_condition_ids=list(SEARCH_CONDITION_IDS),
        whistle_levels=WHISTLE_LEVELS,
        whistle_low_tonality_threshold=WHISTLE_LOW_TONALITY_THRESHOLD,
    )
    response = make_response(html_content)
    response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, proxy-revalidate'
    response.headers['Expires'] = '0'
    response.headers['Pragma'] = 'no-cache'
    return response

# 4) 排行榜 API（canonical model-score profile）
@app.get('/api/rankings_v2')
def api_rankings_v2():
    """Return rankings from the canonical score cache snapshot.

    Response (HTTP 200):
      { "success": true, "data": {
          "heat_board":        [...],   # sorted by heat_score DESC
          "performance_board": [...],   # sorted by profile composite_score DESC
          "model_lookup":      {...}    # model_id -> item dict
      }}
    Error (HTTP 500):
      { "success": false, "error_code": "INTERNAL_ERROR", "error_message": "..." }
    """
    try:
        data = get_rankings_v2()
        return resp_ok(data)
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


def _ladder_date() -> str:
    """Return the ladder date string (YYYY.M.D) based on CST 6:00 daily refresh logic.

    The scoring data is refreshed at 06:00 CST (UTC+8) each day.
    - Before 06:00 CST today → last refresh was yesterday → date is yesterday.
    - After 06:00 CST today  → last refresh was today     → date is today.
    """
    cst = timezone(timedelta(hours=8))
    now = datetime.now(cst)
    d = now.date() if now.hour >= 6 else (now.date() - timedelta(days=1))
    return f"{d.year}.{d.month}.{d.day}"


def _build_ladder_payload(model_lookup: dict, max_items: int) -> dict:
    def composite_score(item):
        s = item.get('composite_score')
        return float(s) if s is not None else None

    def intake_exhaust_score(item):
        if FAN_LADDER_INTAKE_CONDITION_ID is None or FAN_LADDER_EXHAUST_CONDITION_ID is None:
            return None
        cond = item.get('condition_scores') or {}
        intake = cond.get(FAN_LADDER_INTAKE_CONDITION_ID)
        exhaust = cond.get(FAN_LADDER_EXHAUST_CONDITION_ID)
        if intake is None or exhaust is None:
            return None
        return (float(intake) + float(exhaust)) / 2.0

    def radiator_score(item):
        if FAN_LADDER_RADIATOR_CONDITION_ID is None:
            return None
        cond = item.get('condition_scores') or {}
        score = cond.get(FAN_LADDER_RADIATOR_CONDITION_ID)
        return float(score) if score is not None else None

    composite_items = _build_ladder_items(model_lookup, composite_score, max_items)
    intake_exhaust_items = _build_ladder_items(model_lookup, intake_exhaust_score, max_items)
    radiator_items = _build_ladder_items(model_lookup, radiator_score, max_items)

    return {
        'date': _ladder_date(),
        'ladders': {
            'composite': {'name': '综合天梯', 'items': composite_items, 'available': bool(composite_items)},
            'intake_exhaust': {'name': '进排气天梯', 'items': intake_exhaust_items, 'available': bool(intake_exhaust_items)},
            'radiator': {'name': '吹冷排天梯', 'items': radiator_items, 'available': bool(radiator_items)},
        },
    }


def _rebuild_ladder_cache(rankings: dict | None = None) -> dict:
    model_lookup = (rankings or {}).get('model_lookup') or {}
    if not model_lookup:
        rankings = get_rankings_v2()
        model_lookup = rankings.get('model_lookup') or {}
    payload = _build_ladder_payload(model_lookup, FAN_LADDER_MAX_ITEMS)
    with _ladder_cache_lock:
        global _ladder_cache_payload
        _ladder_cache_payload = payload
    return payload


def _get_ladder_cache_payload() -> dict:
    with _ladder_cache_lock:
        cached = _ladder_cache_payload
    if cached is not None:
        return cached
    with _ladder_cache_build_lock:
        with _ladder_cache_lock:
            cached = _ladder_cache_payload
        if cached is not None:
            return cached
        return _rebuild_ladder_cache()


def _on_rankings_warmup(rankings_result: dict, trigger_source: str) -> None:
    try:
        _rebuild_ladder_cache(rankings_result)
    except Exception as e:
        app.logger.warning('[ladder] cache warm-up failed (%s): %s', trigger_source, e)


def _ensure_ladder_warmup_hook_registered() -> None:
    global _ladder_warmup_hook_registered
    with _ladder_hook_lock:
        if _ladder_warmup_hook_registered:
            return
        register_rankings_warmup_hook(_on_rankings_warmup)
        _ladder_warmup_hook_registered = True


_ensure_ladder_warmup_hook_registered()


def _build_ladder_items(model_lookup: dict, score_fn, max_items: int) -> list:
    """Build a sorted ladder item list from model_lookup.

    score_fn(item) -> float | None  — returns the ladder score for an item.
    Items with a None score are excluded.
    Sorting rules (matching problem spec):
      1. round(score) DESC
      2. reference_price ASC (None → placed after priced items in same score group)
      3. model_id DESC (final tie-breaker)
    """
    entries = []
    model_meta_map = model_meta_cache.get_many_model_meta(model_lookup.keys())
    for mid, item in model_lookup.items():
        meta = model_meta_map.get(mid) or {}
        try:
            tier_list = int(meta.get('tier_list', item.get('tier_list', 1)))
        except (TypeError, ValueError):
            tier_list = 1
        if tier_list != 1:
            continue
        score = score_fn(item)
        if score is None:
            continue
        price = meta.get('reference_price', item.get('reference_price'))
        entries.append({
            'model_id':        int(mid),
            'model_name_zh':   meta.get('model_name_zh') or item.get('model_name_zh') or '',
            'model_name_en':   meta.get('model_name_en') or item.get('model_name_en') or '',
            'brand_name':      meta.get('brand_name_zh') or item.get('brand_name_zh') or '',
            'brand_name_zh':   meta.get('brand_name_zh') or item.get('brand_name_zh') or '',
            'brand_name_en':   meta.get('brand_name_en') or item.get('brand_name_en') or '',
            'bearing_type_zh': meta.get('bearing_type_zh') or item.get('bearing_type_zh') or '',
            'bearing_type_en': meta.get('bearing_type_en') or item.get('bearing_type_en') or '',
            'rgb_names_zh':    meta.get('rgb_names_zh') or item.get('rgb_names_zh') or '',
            'whistle_value':   meta.get('whistle_value'),
            'whistle_tonality_missing': bool(meta.get('whistle_tonality_missing')),
            'whistle_data_missing': bool(meta.get('whistle_data_missing')),
            'whistle_points':  [dict(point) for point in (meta.get('whistle_points') or [])],
            'score':           float(score),
            'reference_price': float(price) if price is not None else None,
            'caution':         int(meta.get('caution') or 0),
        })

    def _round_for_tie(score: float) -> int:
        # Use "half up" rounding to match JS Math.round and the UI display of .5 scores.
        return int(math.floor(float(score) + 0.5))

    def _sort_key(e):
        rounded = -_round_for_tie(e['score'])  # negate for DESC
        price_key = e['reference_price'] if e['reference_price'] is not None else float('inf')
        return (rounded, price_key, -e['model_id'])

    entries.sort(key=_sort_key)
    entries = entries[:max_items]

    # Assign Olympic-style ranks (tied rounded scores share the same rank)
    prev_rounded = None
    prev_rank = 0
    for i, e in enumerate(entries, 1):
        rounded = _round_for_tie(e['score'])
        if rounded != prev_rounded:
            rank = i
        else:
            rank = prev_rank
        e['rank'] = rank
        prev_rounded = rounded
        prev_rank = rank

    return entries


@app.get('/api/ladder')
def api_ladder():
    """Return fan ladder (tier list) data for three ladder types.

    Uses a backend ladder snapshot cache derived from the canonical score cache.
    The ladder snapshot is refreshed after rankings warm-up (including the daily
    06:00 CST full refresh) and reused as the frontend data source.

    Response (HTTP 200):
      {
        "success": true,
        "data": {
          "date": "2026.6.2",
          "ladders": {
            "composite":      {"name": "综合天梯",   "items": [...], "available": true},
            "intake_exhaust": {"name": "进排气天梯", "items": [...], "available": true},
            "radiator":       {"name": "吹冷排天梯", "items": [...], "available": true}
          }
        }
      }

    Each item in "items":
      { "rank": int, "model_name_zh": str, "model_name_en": str, "brand_name": str, "bearing_type_zh": str,
        "rgb_names_zh": str, "whistle_value": float|null, "whistle_tonality_missing": bool,
        "whistle_points": list, "score": float, "reference_price": float|null,
        "caution": int }

    caution: 0 = normal display; 1 = show light-orange rounded background on the
      model name in the ladder canvas (indicates possible design/quality defect).
    """
    try:
        _ensure_ladder_warmup_hook_registered()
        return resp_ok(_get_ladder_cache_payload())
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)


# 3) 近期更新 API（懒加载页签调用）
@app.route('/api/recent_updates', methods=['GET'])
def api_recent_updates():
    try:
        items = get_recent_updates(limit=RECENT_UPDATES_LIMIT)
        # 直接返回标准结构，前端用 normalizeApiResponse 解析
        return resp_ok({'items': items})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', str(e), 500)

@app.post('/api/spectrum-models')
def api_spectrum_models():
    """
    用户频谱模型接口：只依赖 spectrum_cache + audio_calib_job，不直接跑 pipeline。
      - 缓存命中且 meta 一致：返回瘦身 model；
      - 无绑定：missing；
      - 有绑定但无有效模型：创建标定任务（purpose='autofix'）提交后台 worker，当前请求标记 rebuilding。

    新版：
      - 默认 param_hash 仍来自 audio_calibration_params.is_default=1；
      - 若 audio_perf_binding.params_json 存在，则优先使用该 params：
          * param_hash 基于 binding.params_json 计算；
          * spectrum_cache / audio_spectrum_model / audio_calib_job 一致性都基于该 hash；
      - 这样不同 perf_batch 可以绑定各自参数，同时 spectrum 模型仍由 (mid,cid) 缓存。
    """
    try:
        data = request.get_json(force=True, silent=True) or {}
        raw_pairs = data.get('pairs') or []
        uniq = _parse_score_condition_pairs(raw_pairs)
        if not uniq:
            return resp_ok({'models': [], 'missing': [], 'rebuilding': []})
        effective_conditions = _resolve_effective_condition_pairs(uniq)
        source_pairs = sorted({
            (mid, source_cid) for (mid, _), source_cid in effective_conditions.items()
            if source_cid is not None
        })
        if not source_pairs:
            return resp_ok({
                'models': [], 'rebuilding': [],
                'missing': [
                    {'model_id': mid, 'condition_id': cid, 'reason': 'no_performance_data'}
                    for mid, cid in uniq
                ],
            })

        # 读取默认参数（用于无绑定自定义参数时的兜底）
        with engine.begin() as conn:
            row = conn.execute(text("""
                SELECT params_json
                FROM audio_calibration_params
                WHERE is_default = 1
                ORDER BY updated_at DESC
                LIMIT 1
            """)).fetchone()
        if not row:
            return resp_err('NO_DEFAULT_PARAMS', '未配置默认标定参数', 500)

        mp = row._mapping
        params_json = mp.get('params_json')
        if isinstance(params_json, str):
            default_params = json.loads(params_json)
        else:
            default_params = params_json or {}

        models, missing, rebuilding = [], [], []
        binding_lookup = _fetch_active_audio_bindings_for_pairs(source_pairs)

        for mid, cid in uniq:
            source_cid = effective_conditions[(mid, cid)]
            if source_cid is None:
                missing.append({'model_id': mid, 'condition_id': cid, 'reason': 'no_performance_data'})
                continue
            # 1) 尝试读取绑定，拿 audio_batch_id + 可能存在的 params_json
            binding = binding_lookup.get((mid, source_cid))
            if not binding:
                slog.info(
                    "[/api/spectrum-models] pair=(%s,%s) no binding → missing(no_audio_bound)",
                    mid, source_cid
                )
                missing.append({'model_id': mid, 'condition_id': cid, 'reason': 'no_audio_bound'})
                continue

            audio_batch_id = (binding.get('audio_batch_id') or '').strip()
            if not audio_batch_id:
                missing.append({'model_id': mid, 'condition_id': cid, 'reason': 'no_audio_batch_id'})
                continue

            # audio_data_hash comes from audio_batch.data_hash (fetched in the binding query)
            binding_audio_data_hash = str(binding.get('audio_data_hash') or '')

            # 1.1) 解析绑定里的 params_json（若有）
            raw_bind_params = binding.get('params_json')
            bind_params = None
            if isinstance(raw_bind_params, str) and raw_bind_params.strip():
                try:
                    bind_params = json.loads(raw_bind_params)
                except Exception:
                    bind_params = None
            elif isinstance(raw_bind_params, dict):
                bind_params = raw_bind_params

            # 1.2) 决定本对 (mid,cid) 所使用的参数
            params_for_pair = bind_params if isinstance(bind_params, dict) and bind_params else default_params
            try:
                param_hash = hashlib.sha1(
                    json.dumps(params_for_pair, sort_keys=True, separators=(',', ':')).encode('utf-8')
                ).hexdigest()
            except Exception as e:
                return resp_err('PARAM_HASH_FAIL', f'参数哈希计算失败: {e}', 500)

            # 2) 先尝试读取缓存
            j = spectrum_cache.load(mid, source_cid)
            cur_meta = (j.get('meta') if isinstance(j, dict) else {}) or {}
            cur_model_raw = (j.get('model') if isinstance(j, dict) else {}) or {}
            slog.info(
                "[/api/spectrum-models] pair=(%s,%s) cache_exists=%s",
                mid, cid, bool(j)
            )

            # 3) 一致性校验：cache meta 必须与当前有效 binding 完全匹配
            cached_ok = False
            if cur_meta:
                meta_abid = str(cur_meta.get('audio_batch_id') or '')
                meta_param = str(cur_meta.get('param_hash') or '')
                meta_audio = str(cur_meta.get('audio_data_hash') or '')
                cached_ok = (
                    meta_abid == audio_batch_id and
                    meta_param == param_hash and
                    bool(meta_audio) and
                    (not binding_audio_data_hash or meta_audio == binding_audio_data_hash) and
                    bool(cur_model_raw)
                )
                slog.info(
                    "  check cache: meta_abid=%s cur_abid=%s meta_param=%s cur_param=%s "
                    "meta_audio=%s bind_audio=%s -> ok=%s",
                    meta_abid, audio_batch_id, meta_param, param_hash,
                    meta_audio, binding_audio_data_hash, cached_ok
                )

            if cached_ok:
                # 4) 缓存一致，返回瘦身后的模型
                slim = _slim_spectrum_model_for_client(cur_model_raw)
                models.append({
                    'key': f'{mid}_{cid}',
                    'model_id': mid,
                    'condition_id': cid,
                    'source_condition_id': source_cid,
                    'model': slim,
                    'type': j.get('type') or 'spectrum_v2'
                })
                continue

            # 5) 缓存不满足要求 → 调用 admin 内部 autofix API 请求重建
            try:
                result = call_admin_autofix_api(
                    audio_batch_id=audio_batch_id,
                    model_id=mid,
                    condition_id=source_cid,
                    params=params_for_pair,
                    param_hash=param_hash
                )
                
                if result:
                    # Successfully requested rebuild from admin
                    job_id = result.get('job_id')
                    if job_id:
                        rebuilding.append({
                            'model_id': mid,
                            'condition_id': cid,
                            'job_id': int(job_id)
                        })
                    else:
                        # No job_id returned, but call succeeded
                        rebuilding.append({'model_id': mid, 'condition_id': cid})
                else:
                    # Failed to call admin API, still mark as rebuilding but without job_id
                    slog.warning("  call_admin_autofix_api failed for pair (%s, %s)", mid, cid)
                    rebuilding.append({'model_id': mid, 'condition_id': cid})
                    
            except Exception as e:
                slog.exception("  call_admin_autofix_api exception: %s", e)
                rebuilding.append({'model_id': mid, 'condition_id': cid})

        return resp_ok({'models': models, 'missing': missing, 'rebuilding': rebuilding})
    except Exception as e:
        app.logger.exception(e)
        return resp_err('INTERNAL_ERROR', f'频谱模型接口异常: {e}', 500)

def _update_announcement_cache():
    global announcement_cache, _announcement_state
    now = announcement_now()
    active_rows = fetch_all("""
      SELECT id, content_text_zh, content_text_en, starts_at, ends_at
      FROM announcements
      WHERE is_valid=1
        AND starts_at <= :now
        AND (ends_at IS NULL OR :now < ends_at)
      ORDER BY sort_order ASC, created_at DESC, id DESC
    """, {'now': now})
    upcoming_rows = fetch_all("""
      SELECT id, content_text_zh, content_text_en, starts_at, ends_at
      FROM announcements
      WHERE is_valid=1
        AND starts_at > :now
        AND (ends_at IS NULL OR ends_at > starts_at)
      ORDER BY starts_at ASC, id DESC
    """, {'now': now})
    _announcement_state = build_announcement_state(active_rows or [], upcoming_rows or [])
    announcement_cache = _announcement_state['active']


def refresh_announcement_cache():
    """
    每 60 秒轮询一次公告表，缓存当前可展示的公告以及即将生效的预定公告。
    同时计算指纹（fingerprint），用于前端检测公告状态变化，包括 starts_at 到期自动生效。
    """
    # Stagger startup across Gunicorn workers so multiple workers don't all query
    # the announcements table at the exact same moment when the app boots.
    import random as _rand
    time.sleep(_rand.uniform(0, 15))
    while True:
        try:
            _update_announcement_cache()
        except Exception as e:
            app.logger.warning("更新公告缓存失败: %s", e)
        time.sleep(60)


def get_announcement_meta() -> dict:
    """Return lightweight announcement fingerprint metadata for piggyback inclusion in API responses."""
    return {
        'fingerprint': _announcement_state.get('fingerprint', ''),
        'next_change_at': _announcement_state.get('next_change_at'),
    }

threading.Thread(target=refresh_announcement_cache, daemon=True).start()

@app.get('/api/announcement')
def api_announcement():
    """
    返回完整公告状态，供前端在指纹变化时刷新用。
      active: 当前可展示的公告列表
      upcoming: 预定未来生效的公告列表（含 starts_at）
      fingerprint: 有效公告状态的指纹，前端用于检测变化
      next_change_at: 下次状态预期变化时间（用于前端精准定时重取）
      item / items: 兼容旧字段
    """
    state = _announcement_state
    next_change = state.get('next_change_at')
    if next_change and datetime.fromisoformat(next_change) <= datetime.now(timezone.utc):
        try:
            _update_announcement_cache()
            state = _announcement_state
        except Exception:
            app.logger.exception('按计划刷新公告缓存失败')
    active = state.get('active') or []
    upcoming = state.get('upcoming') or []
    primary = active[0] if active else None
    return resp_ok({
        'items': active,
        'item': primary,
        'active': active,
        'upcoming': upcoming,
        'fingerprint': state.get('fingerprint', ''),
        'next_change_at': state.get('next_change_at'),
    })


# =========================================
# Sweep Audio Playback API
# =========================================
@app.post('/api/sweep-audio')
def api_sweep_audio():
    try:
        data = request.get_json(force=True, silent=True) or {}
        
        # 解析参数 / Parse parameters
        try:
            model_id = int(data.get('model_id') or 0)
            condition_id = int(data.get('condition_id') or 0)
            target_rpm = float(data.get('target_rpm') or 0)
            source_rpm = data.get('source_rpm')
            if source_rpm is not None:
                source_rpm = float(source_rpm)
            expected_source_cid = data.get('expected_source_condition_id')
            if expected_source_cid is not None:
                expected_source_cid = int(expected_source_cid)
        except (ValueError, TypeError) as e:
            return resp_err('INVALID_INPUT', f'参数格式错误: {e}', 400)
        
        # 验证参数 / Validate parameters
        if model_id <= 0 or condition_id <= 0:
            return resp_err('INVALID_INPUT', '缺少 model_id 或 condition_id', 400)
        if target_rpm <= 0:
            return resp_err('INVALID_INPUT', f'target_rpm 必须为正数: {target_rpm}', 400)
        
        source_cid = _resolve_effective_condition_pairs(
            [(model_id, condition_id)],
        )[(model_id, condition_id)]
        if source_cid is None:
            return resp_err('MODEL_NOT_FOUND', 'No valid performance data for this model/condition', 404)
        if expected_source_cid is not None and expected_source_cid != source_cid:
            return resp_err('CONDITION_SOURCE_CHANGED', 'Performance data changed; refresh the chart before playback', 409)

        # Cache and recording identity must match the curve's physical source.
        cached_model = spectrum_cache.load(model_id, source_cid)
        if not cached_model or not isinstance(cached_model, dict):
            return resp_err('MODEL_NOT_FOUND', f'未找到 model_id={model_id}, condition_id={condition_id} 的缓存模型', 404)
        
        model_json = cached_model.get('model')
        if not model_json or not isinstance(model_json, dict):
            return resp_err('MODEL_INVALID', '缓存模型数据无效', 500)
        
        # 2) 验证是否包含 sweep_frame_index
        if not audio_player.validate_model_has_frame_index(model_json):
            return resp_err('SWEEP_INDEX_MISSING', '模型中缺少 sweep_frame_index 或数据无效', 404)
        
        app.logger.info('[sweep-audio] Using sweep_frame_index for model_id=%s, condition_id=%s, target_rpm=%s', 
                       model_id, source_cid, target_rpm)
        
        # 3) 生成音频（duration_sec 已废弃，固定使用内部 TARGET_DURATION_SEC）
        try:
            if source_rpm is None:
                wav_bytes, metadata = audio_player.generate_sweep_audio(
                    model_json, target_rpm, duration_sec=None
                )
            else:
                wav_bytes, metadata = audio_player.generate_sweep_transition(
                    model_json, source_rpm, target_rpm
                )
        except ValueError as e:
            return resp_err('AUDIO_GENERATION_FAILED', f'音频生成失败: {e}', 400)
        except Exception as e:
            app.logger.exception('audio_player.generate_sweep_audio error: %s', e)
            return resp_err('AUDIO_GENERATION_ERROR', f'音频生成异常: {e}', 500)
        
        from app.audio_services.wav_response import sweep_audio_response

        extra_headers = {}
        if source_rpm is not None:
            extra_headers['X-Transition-Duration-Sec'] = metadata['transition_duration_sec']
        return sweep_audio_response(wav_bytes, target_rpm, metadata, extra_headers)
        
    except Exception as e:
        app.logger.exception('api_sweep_audio error: %s', e)
        return resp_err('INTERNAL_ERROR', f'接口异常: {e}', 500)
    
@app.post('/api/whistle-audio')
def api_whistle_audio():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return resp_err('INVALID_INPUT', 'Expected a JSON object', 400)
    try:
        raw_id = data.get('model_id')
        model_id = int(raw_id)
        if isinstance(raw_id, bool) or str(model_id) != str(raw_id) or model_id <= 0:
            raise ValueError('model_id must be a positive integer')
    except (TypeError, ValueError, OverflowError):
        return resp_err('INVALID_INPUT', 'model_id must be a positive integer', 400)
    try:
        wav, metadata = generate_whistle_audio(fetch_all, model_id)
    except WhistleAudioUnavailable:
        return resp_err('WHISTLE_AUDIO_UNAVAILABLE', 'No whistle recording is available', 404)
    except Exception:
        app.logger.exception('Whistle audio generation failed for model=%s', model_id)
        return resp_err('AUDIO_GENERATION_ERROR', 'Audio generation failed', 500)
    response = make_response(wav)
    response.headers['Content-Type'] = 'audio/wav'
    response.headers['Cache-Control'] = 'no-store'
    response.headers['X-Target-RPM'] = str(metadata['rpm'])
    response.headers['X-Condition-ID'] = str(metadata['condition_id'])
    response.headers['X-Duration-Sec'] = str(metadata['duration_sec'])
    response.headers['X-Source-Version'] = metadata['source_version']
    return response


# =========================================
# Gallery API (public – read-only)
# =========================================
from app import gallery_services as _gallery

@app.route('/api/gallery/<int:model_id>')
def api_gallery_list(model_id):
    """Return gallery metadata for a model, including video_BV and derived poster URLs."""
    try:
        items = _gallery.list_gallery(model_id)
        video_bv = None
        try:
            rows = fetch_all(
                "SELECT video_BV FROM fan_model WHERE model_id = :mid LIMIT 1",
                {'mid': model_id}
            )
            if rows:
                raw = (rows[0].get('video_BV') or '').strip()
                video_bv = raw if raw else None
        except sa_exc.SQLAlchemyError as e:
            # Only degrade gracefully if the column is missing; propagate other DB errors.
            msg = str(getattr(e, "orig", e))
            lower_msg = msg.lower()
            if "unknown column" in lower_msg or "no such column" in lower_msg:
                video_bv = None
            else:
                raise

        # Compute video_poster_url: local BV poster cache URL, or None.
        video_poster_url = _gallery.get_cached_bv_poster_url(video_bv) if video_bv else None
        video_poster_url = video_poster_url or None  # normalise '' → None

        # Compute lighting_preferred_thumb_url:
        #   1. BV poster (local cache)
        #   2. first gallery thumb
        #   3. None
        first_thumb = items[0]['thumb_url'] if items else None
        lighting_preferred_thumb_url = video_poster_url or first_thumb or None

        return resp_ok({
            'items': items,
            'video_BV': video_bv,
            'video_poster_url': video_poster_url,
            'lighting_preferred_thumb_url': lighting_preferred_thumb_url,
        })
    except Exception as e:
        app.logger.exception('api_gallery_list error: %s', e)
        return resp_err('INTERNAL_ERROR', f'接口异常: {e}', 500)


@app.route('/api/gallery/thumb/<path:filename>')
def api_gallery_thumb(filename):
    """Serve a gallery thumbnail."""
    if not _gallery.is_valid_filename(filename):
        abort(404)
    if not _gallery.ensure_thumbnail(filename):
        abort(404)
    thumbs = _gallery.thumbs_dir()
    return send_from_directory(thumbs, filename)


@app.route('/api/gallery/original/<path:filename>')
def api_gallery_original(filename):
    """Serve a gallery original image."""
    if not _gallery.is_valid_filename(filename):
        abort(404)
    originals = _gallery.originals_dir()
    return send_from_directory(originals, filename)


def _is_valid_bv_poster_filename(filename: str) -> bool:
    """Return True if *filename* is a safe BV poster filename: {BVxxx}.{allowed_ext}."""
    return _gallery.is_valid_bv_poster_filename(filename)


@app.route('/api/gallery/bilibili-poster/<path:filename>')
def api_gallery_bilibili_poster(filename):
    """Serve a locally-cached BV poster image."""
    if not _is_valid_bv_poster_filename(filename):
        abort(404)
    bvid = filename.rsplit('.', 1)[0]
    cached_url = _gallery.get_cached_bv_poster_url(bvid)
    if not cached_url:
        abort(404)
    poster_dir = _gallery.bilibili_posters_dir()
    return send_from_directory(poster_dir, cached_url.rsplit('/', 1)[-1])

# =========================================
# BV Poster Orphan Cleanup (daily, file-locked)
# =========================================

def _bv_poster_cleanup_loop():
    """Background daemon thread: remove orphan BV poster files once per day.

    Cross-worker deduplication uses the same startup_lock pattern as other
    background threads in this file (a cross-process file lock so that only
    one Gunicorn worker runs each daily sweep).
    """
    import random as _rand
    # Stagger initial sleep across workers (1–5 min) to avoid simultaneous
    # DB queries right after all workers start up.
    _CLEANUP_STARTUP_STAGGER_SEC = (60, 300)
    time.sleep(_rand.uniform(*_CLEANUP_STARTUP_STAGGER_SEC))
    while True:
        _lock_path = os.path.join(tempfile.gettempdir(), 'fancool_bv_poster_cleanup.lock')
        try:
            with startup_lock(_lock_path) as acquired:
                if acquired:
                    try:
                        rows = fetch_all("SELECT DISTINCT video_BV FROM fan_model WHERE video_BV IS NOT NULL AND video_BV != ''")
                        active_bvids = {(r.get('video_BV') or '').strip() for r in rows}
                        active_bvids.discard('')
                        deleted = _gallery.cleanup_orphan_bv_posters(active_bvids)
                        if deleted:
                            app.logger.info('[bv_poster_cleanup] deleted %d orphan poster(s)', deleted)
                    except Exception as exc:
                        app.logger.warning('[bv_poster_cleanup] error during sweep: %s', exc)
        except Exception as exc:
            app.logger.warning('[bv_poster_cleanup] lock error: %s', exc)
        # Sleep until the same time tomorrow (approximately 24 h).
        time.sleep(86400)


threading.Thread(target=_bv_poster_cleanup_loop, daemon=True, name='bv-poster-cleanup').start()


# =========================================
# Entrypoint
# =========================================
if __name__ == '__main__':
    app.logger.setLevel(logging.WARNING)
    app.run(host='0.0.0.0', port=5001, debug=False, use_reloader=False)
