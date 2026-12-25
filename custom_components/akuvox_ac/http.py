from __future__ import annotations

import datetime as dt
import hashlib
import inspect
import json
import logging
import math
import platform
import re
import secrets
import time
from functools import partial
from datetime import timedelta
from pathlib import Path
from collections import OrderedDict
from typing import Any, Dict, Iterable, List, Optional, Mapping, Set, Tuple
from urllib.parse import urlencode, urlsplit, unquote

from aiohttp import web
from homeassistant.components.http.view import HomeAssistantView
from homeassistant.components.http.auth import async_sign_path
try:
    from homeassistant.components.http.const import (
        KEY_HASS_REFRESH_TOKEN_ID,
        KEY_HASS_USER,
    )
except ImportError:  # pragma: no cover - compatibility for older/stubbed HA installs
    from homeassistant.components.http.const import KEY_HASS_REFRESH_TOKEN_ID

    KEY_HASS_USER = "hass_user"
from homeassistant.components.persistent_notification import async_create as notify
from homeassistant.core import HomeAssistant

from homeassistant.helpers.network import get_url
from homeassistant.util import dt as dt_util

from .const import (
    DOMAIN,
    CONF_DEVICE_GROUPS,
    CONF_DEVICE_MODEL,
    CONF_RELAY_ROLES,
    CONF_AUTO_REBOOT,
    INTEGRATION_VERSION,
    INTEGRATION_VERSION_LABEL,
    DEFAULT_DIAGNOSTICS_HISTORY_LIMIT,
    MIN_DIAGNOSTICS_HISTORY_LIMIT,
    MAX_DIAGNOSTICS_HISTORY_LIMIT,
    MIN_HEALTH_CHECK_INTERVAL,
    MAX_HEALTH_CHECK_INTERVAL,
    EVENT_INBOUND_CALL,
    INBOUND_CALL_RESULT_APPROVED,
    INBOUND_CALL_RESULT_APPROVED_KEY_HOLDER,
    INBOUND_CALL_RESULT_DENIED,
    DEFAULT_ACCESS_HISTORY_LIMIT,
    MIN_ACCESS_HISTORY_LIMIT,
    MAX_ACCESS_HISTORY_LIMIT,
    DEFAULT_ACCESS_HISTORY_RETENTION_DAYS,
    MIN_ACCESS_HISTORY_RETENTION_DAYS,
    MAX_ACCESS_HISTORY_RETENTION_DAYS,
    DEFAULT_DEVICE_MODEL,
    DEFAULT_POLL_INTERVAL,
    AKUVOX_DEVICE_MODELS,
)

from .relay import (
    alarm_capable as relay_alarm_capable,
    door_relays,
    normalize_roles as normalize_relay_roles,
)
from .ha_id import ha_id_from_int, is_ha_id, normalize_ha_id, normalize_user_id
from .access_history import (
    AccessHistory,
    access_history_retention_cutoff,
    access_history_storage_limit,
    categorize_event,
    schedule_access_history_persist,
)
from .reboot_schedule import normalize_reboot_schedule
from .phone import normalize_phone_number
from .pin import normalize_pin, validate_pin
from .guest_access import (
    ALLOWED_GUEST_ACTIONS,
    GUEST_ACTION_LABELS,
    access_schedule_is_active,
    next_access_schedule_start,
    hikvision_digest_fields,
    hikvision_digest_ha1,
    hikvision_digest_nonce_count,
    MAX_HIKVISION_BODY,
    hash_guest_secret,
    new_guest_secret,
    normalize_ip_address,
    normalize_license_plate,
    normalize_guest_grants,
    custom_toggle_action_parts,
    parse_hikvision_notification,
    resolve_anpr_event_direction,
    sanitize_guest_action_config,
    verify_guest_secret,
    verify_hikvision_digest,
)
from .anpr_history import build_vehicle_summary

COMPONENT_ROOT = Path(__file__).parent
STATIC_ROOT = COMPONENT_ROOT / "www"
FACE_DATA_PATH = "/api/AK_AC/FaceData"
FACE_FILE_EXTENSIONS = ("jpg", "jpeg", "png", "webp")
SUPPORT_BUNDLE_LOG_TAIL_BYTES = 192 * 1024
SUPPORT_BUNDLE_MAX_LOG_LINES = 240
SUPPORT_BUNDLE_REQUEST_LIMIT = min(40, MAX_DIAGNOSTICS_HISTORY_LIMIT)
SUPPORT_BUNDLE_VALUE_TEXT_LIMIT = 1200

EXIT_PERMISSION_MATCH = "match"
EXIT_PERMISSION_WORKING_DAYS = "working_days"
EXIT_PERMISSION_ALWAYS = "always"
_TIME_ONLY_TEXT_RE = re.compile(r"^\d{1,2}:\d{2}(?::\d{2})?(?:\.\d+)?$")


def _component_face_dir() -> Path:
    """Return the canonical location for bundled face assets."""

    return (COMPONENT_ROOT / "www" / "FaceData").resolve()


def face_storage_dir(hass: HomeAssistant) -> Path:
    """Return the persistent storage location for uploaded face images."""

    base = Path(hass.config.path(DOMAIN))
    return (base / "FaceData").resolve()


def _legacy_face_dir(hass: HomeAssistant) -> Path:
    """Legacy location used by earlier builds for face images."""

    root = Path(hass.config.path("www"))
    return (root / "AK_Access_ctrl" / "FaceData").resolve()


def _folder_migration_candidates(hass: HomeAssistant) -> List[Path]:
    """Return possible legacy integration roots for migration."""

    candidates = [Path(hass.config.path("custom_components"))]
    try:
        config_root = Path(hass.config.path())
    except Exception:
        config_root = None
    if config_root is not None:
        candidates.extend([config_root, config_root.parent])
    for base in list(candidates):
        try:
            candidates.append(Path(str(base)))
        except Exception:
            continue
    seen: Set[Path] = set()
    unique: List[Path] = []
    for base in candidates:
        try:
            resolved = base.resolve()
        except Exception:
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        unique.append(resolved)
    return unique


def _maybe_migrate_component_folder(hass: HomeAssistant) -> bool:
    """Ensure the integration folder matches the domain name."""

    migrated = False
    for base in _folder_migration_candidates(hass):
        legacy_dir = base / "AK_Access_ctrl"
        target_dir = base / DOMAIN
        if not legacy_dir.exists() or target_dir.exists():
            continue
        try:
            legacy_dir.rename(target_dir)
        except Exception:
            continue
        else:
            migrated = True
    return migrated


def _face_candidate(base: Path, user_id: str, ext: str) -> Optional[Path]:
    try:
        candidate = (base / f"{user_id}.{ext}").resolve()
        candidate.relative_to(base)
    except Exception:
        return None
    return candidate


def _face_file_exists_in(base: Path, user_id: str) -> bool:
    for ext in FACE_FILE_EXTENSIONS:
        candidate = _face_candidate(base, user_id, ext)
        if candidate is not None and candidate.is_file():
            return True
    return False


def _remove_face_files(hass: HomeAssistant, user_id: str) -> None:
    removal_keys = {str(user_id or "").strip()}
    canonical = normalize_user_id(user_id)
    if canonical:
        removal_keys.add(canonical)
    removal_keys = {key for key in removal_keys if key}
    if not removal_keys:
        return

    face_dirs: List[Path] = []
    try:
        face_dirs.append(face_storage_dir(hass))
    except Exception:
        pass
    face_dirs.append(_component_face_dir())
    try:
        face_dirs.append(_legacy_face_dir(hass))
    except Exception:
        pass

    for base in face_dirs:
        try:
            resolved_base = base.resolve()
        except Exception:
            continue
        for ext in FACE_FILE_EXTENSIONS:
            for removal_key in removal_keys:
                candidate = _face_candidate(resolved_base, removal_key, ext)
                if candidate is None:
                    continue
                if candidate.exists():
                    try:
                        candidate.unlink()
                    except Exception:
                        continue


def _normalize_exit_permission_http(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        return EXIT_PERMISSION_ALWAYS if value else EXIT_PERMISSION_MATCH
    text = str(value).strip().lower()
    if not text:
        return None
    cleaned = text.replace("-", "_").replace(" ", "_")
    if cleaned in {"match", "matching", "same_as_entry", "default"}:
        return EXIT_PERMISSION_MATCH
    if cleaned in {"working_days", "work_days", "workingdays", "workdays"}:
        return EXIT_PERMISSION_WORKING_DAYS
    if cleaned in {
        "always",
        "always_allow",
        "always_permit",
        "always_permit_exit",
        "24_7",
        "24x7",
        "1",
        "true",
        "yes",
    }:
        return EXIT_PERMISSION_ALWAYS
    if cleaned in {
        EXIT_PERMISSION_MATCH,
        EXIT_PERMISSION_WORKING_DAYS,
        EXIT_PERMISSION_ALWAYS,
    }:
        return cleaned
    return None


def _face_image_exists(hass: HomeAssistant, user_id: str) -> bool:
    if not user_id:
        return False
    try:
        persistent_dir = face_storage_dir(hass)
        if _face_file_exists_in(persistent_dir, user_id):
            return True
    except Exception:
        pass
    try:
        if _face_file_exists_in(_component_face_dir(), user_id):
            return True
    except Exception:
        pass
    try:
        legacy_dir = _legacy_face_dir(hass)
    except Exception:
        return False
    try:
        return _face_file_exists_in(legacy_dir, user_id)
    except Exception:
        return False


def _parse_access_date(value: Any) -> Optional[dt.date]:
    """Normalize stored access dates to ``date`` objects."""

    if value is None:
        return None

    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return value

    if isinstance(value, dt.datetime):
        return value.date()

    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            base = text.split("T", 1)[0]
            parsed = dt.datetime.strptime(base, "%Y-%m-%d")
        except ValueError:
            return None
        return parsed.date()

    return None


def _extract_license_plates(record: Mapping[str, Any]) -> List[str]:
    if not isinstance(record, Mapping):
        return []

    raw = record.get("license_plate")
    if not isinstance(raw, (list, tuple)):
        raw = record.get("LicensePlate")

    result: List[str] = []
    if not isinstance(raw, (list, tuple)):
        return result

    seen: Set[str] = set()
    for entry in raw:
        text = ""
        if isinstance(entry, str):
            text = entry.strip()
        elif isinstance(entry, Mapping):
            candidate = (
                entry.get("Plate")
                or entry.get("plate")
                or entry.get("value")
                or entry.get("Value")
            )
            if candidate is not None:
                text = str(candidate).strip()
        if not text:
            continue
        text = text.upper()
        lowered = text.lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        result.append(text)
        if len(result) >= 5:
            break

    return result


def _normalize_boolish(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if not lowered:
            return None
        if lowered in {"1", "true", "yes", "y", "on"}:
            return True
        if lowered in {"0", "false", "no", "n", "off"}:
            return False
    return None


def _stringify_device_field(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(int(value) if isinstance(value, bool) else value)
    if isinstance(value, bytes):
        try:
            return value.decode()
        except Exception:
            return None
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned or None
    return str(value)


def _sanitise_device_record(record: Optional[Dict[str, Any]]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not isinstance(record, dict):
        return out
    for key, value in record.items():
        if isinstance(value, (dict, list, tuple, set)):
            continue
        coerced = _stringify_device_field(value)
        if coerced is not None:
            out[str(key)] = coerced
    return out


def _build_face_upload_payload(
    profile: Dict[str, Any],
    device_record: Optional[Dict[str, Any]],
    user_id: str,
    face_reference: str,
) -> Dict[str, Any]:
    base = _sanitise_device_record(device_record)
    payload: Dict[str, Any] = dict(base)

    payload["UserID"] = str(user_id)
    payload["UserId"] = str(user_id)
    payload["Name"] = str(profile.get("name") or payload.get("Name") or user_id)

    groups = profile.get("groups") if isinstance(profile.get("groups"), list) else []
    primary_group = None
    if isinstance(groups, list):
        for g in groups:
            if g not in (None, ""):
                primary_group = str(g)
                break
    if not primary_group:
        primary_group = payload.get("Group") or "Default"
    payload["Group"] = str(primary_group)

    schedule_id = str(profile.get("schedule_id") or payload.get("ScheduleID") or "").strip()
    if schedule_id:
        payload["ScheduleID"] = schedule_id
    schedule_name = profile.get("schedule_name") or payload.get("Schedule") or "24/7 Access"
    payload["Schedule"] = str(schedule_name)

    pin_present = False
    pin_value: Any = None
    for key in ("pin", "PrivatePIN", "private_pin", "Pin"):
        if isinstance(profile, Mapping) and key in profile:
            pin_present = True
            pin_value = profile.get(key)
            break

    if pin_present:
        if pin_value in (None, ""):
            payload["PrivatePIN"] = ""
        else:
            payload["PrivatePIN"] = normalize_pin(pin_value)
        for alias in ("Pin", "PIN"):
            payload.pop(alias, None)
    else:
        for key in ("PrivatePIN", "Pin", "PIN"):
            if key in payload:
                payload[key] = normalize_pin(payload[key])

    phone = profile.get("phone")
    if phone is None:
        phone = payload.get("PhoneNum") or payload.get("Phone")
    if phone is not None:
        payload["PhoneNum"] = normalize_phone_number(phone)
        if "Phone" in payload:
            payload["Phone"] = payload["PhoneNum"]

    access_level = profile.get("access_level")
    if access_level not in (None, ""):
        payload["Level"] = str(access_level)

    key_holder_value = profile.get("key_holder")
    parsed = _normalize_boolish(key_holder_value)
    if parsed is None:
        parsed = _normalize_boolish(payload.get("KeyHolder"))
    payload["KeyHolder"] = "1" if parsed else "0"

    if "WebRelay" not in payload:
        payload["WebRelay"] = "0"

    if face_reference not in (None, ""):
        reference_text = str(face_reference).strip()
        filename = face_filename_from_reference(reference_text, user_id)
        if filename:
            payload["FaceFileName"] = filename
            payload["importFile"] = {"fileName": filename, "fileData": {}}
        normalized_reference = reference_text.replace("\\", "/").lower()
        if normalized_reference.startswith("/mnt/face/") or normalized_reference.startswith(
            "mnt/face/"
        ):
            payload.pop("FaceUrl", None)
        elif reference_text and not filename:
            payload["FaceUrl"] = reference_text

    payload.pop("faceInfo", None)
    if payload.get("FaceUrl") or payload.get("FaceFileName"):
        payload["FaceRegister"] = 1
    else:
        payload.pop("FaceRegister", None)
    payload.setdefault("Type", "0")

    return payload


RESERVATION_TTL_MINUTES = 2
SIGNED_API_PATHS: Dict[str, str] = {
    "state": "/api/akuvox_ac/ui/state",
    "action": "/api/akuvox_ac/ui/action",
    "settings": "/api/akuvox_ac/ui/settings",
    "session": "/api/akuvox_ac/ui/session",
    "impersonation": "/api/akuvox_ac/ui/impersonation",
    "phones": "/api/akuvox_ac/ui/phones",
    "diagnostics": "/api/akuvox_ac/ui/diagnostics",
    "support_bundle": "/api/akuvox_ac/ui/support_bundle",
    "reserve_id": "/api/akuvox_ac/ui/reserve_id",
    "release_id": "/api/akuvox_ac/ui/release_id",
    "reservation_ping": "/api/akuvox_ac/ui/reservation_ping",
    "upload_face": "/api/akuvox_ac/ui/upload_face",
    "remote_enrol": "/api/akuvox_ac/ui/remote_enrol",
    "devices": "/api/akuvox_ac/ui/devices",
    "service_edit_user": "/api/services/akuvox_ac/edit_user",
    "service_hacs_update_check": "/api/services/akuvox_ac/hacs_update_check",
    "service_sync_now": "/api/services/akuvox_ac/sync_now",
    "service_force_full_sync": "/api/services/akuvox_ac/force_full_sync",
    "service_refresh_events": "/api/services/akuvox_ac/refresh_events",
    "service_reboot_device": "/api/services/akuvox_ac/reboot_device",
    "service_open_gate": "/api/services/akuvox_ac/open_gate",
    "service_set_relay_delay": "/api/services/akuvox_ac/set_relay_delay",
    "service_delete_user": "/api/services/akuvox_ac/delete_user",
    "service_reactivate_temporary_user": "/api/services/akuvox_ac/reactivate_temporary_user",
}
ALLOWED_DASHBOARD_SERVICE_PROXY: Set[str] = {
    "add_missing_users",
    "add_temporary_user",
    "add_user",
    "create_group",
    "delete_groups",
    "delete_user",
    "edit_user",
    "force_full_sync",
    "hacs_update_check",
    "hacs_update_install",
    "open_gate",
    "reactivate_temporary_user",
    "reboot_device",
    "refresh_events",
    "set_relay_delay",
    "set_user_groups",
    "sync_now",
    "upload_face",
}
DASHBOARD_SESSION_HEADER = "X-Akuvox-Dashboard-Token"
DASHBOARD_SESSION_TTL_SECONDS = 60 * 60

_LOGGER = logging.getLogger(__name__)


CALL_LOG_LOOKBACK_SECONDS_DEFAULT = 60
CALL_LOG_LOOKBACK_MIN_SECONDS = 5
CALL_LOG_LOOKBACK_MAX_SECONDS = 600


def _request_hass_user(request: web.Request) -> Any:
    try:
        return request.get(KEY_HASS_USER)
    except Exception:
        return None


def _ha_user_id(user: Any) -> str:
    return str(getattr(user, "id", "") or "").strip()


def _ha_user_name(user: Any) -> str:
    for attr in ("name", "username", "email"):
        value = getattr(user, attr, None)
        if value not in (None, ""):
            text = str(value).strip()
            if text:
                return text
    return _ha_user_id(user) or "Home Assistant user"


def _ha_user_is_admin(user: Any) -> bool:
    try:
        return bool(getattr(user, "is_admin", False))
    except Exception:
        return False


def _ha_user_is_active(user: Any) -> bool:
    try:
        return bool(getattr(user, "is_active", True))
    except Exception:
        return True


def _dashboard_access_denied_response() -> web.Response:
    return web.json_response(
        {"ok": False, "error": "dashboard access denied"},
        status=403,
    )


def _dashboard_sessions(hass: HomeAssistant) -> Dict[str, Dict[str, Any]]:
    root = hass.data.setdefault(DOMAIN, {})
    if not isinstance(root, dict):
        return {}
    sessions = root.setdefault("dashboard_sessions", {})
    if not isinstance(sessions, dict):
        sessions = {}
        root["dashboard_sessions"] = sessions
    now = time.time()
    for token, session in list(sessions.items()):
        try:
            expires_at = float((session or {}).get("expires_at") or 0)
        except Exception:
            expires_at = 0
        if expires_at <= now:
            sessions.pop(token, None)
    return sessions


def _dashboard_session_token_from_request(request: web.Request) -> str:
    try:
        token = request.headers.get(DASHBOARD_SESSION_HEADER)
    except Exception:
        token = None
    if not token:
        try:
            token = request.query.get("dashboardToken")
        except Exception:
            token = None
    return str(token or "").strip()


def _request_dashboard_session(
    hass: HomeAssistant, request: web.Request
) -> Optional[Dict[str, Any]]:
    token = _dashboard_session_token_from_request(request)
    if not token:
        return None
    sessions = _dashboard_sessions(hass)
    session = sessions.get(token)
    if not isinstance(session, dict):
        return None
    try:
        expires_at = float(session.get("expires_at") or 0)
    except Exception:
        expires_at = 0
    if expires_at <= time.time():
        sessions.pop(token, None)
        return None
    session["expires_at"] = time.time() + DASHBOARD_SESSION_TTL_SECONDS
    return session


def _create_dashboard_session(hass: HomeAssistant, user: Any) -> Dict[str, Any]:
    token = secrets.token_urlsafe(32)
    expires_at = time.time() + DASHBOARD_SESSION_TTL_SECONDS
    session = {
        "token": token,
        "expires_at": expires_at,
        "user_id": _ha_user_id(user),
        "user_name": _ha_user_name(user),
        "is_admin": _ha_user_is_admin(user),
        "dashboard_access": True,
    }
    _dashboard_sessions(hass)[token] = session
    return dict(session)


def _dashboard_allowed_user_ids(settings: Any) -> Set[str]:
    if not settings or not hasattr(settings, "get_dashboard_access"):
        return set()
    try:
        config = settings.get_dashboard_access()
    except Exception:
        return set()
    raw = config.get("allowed_user_ids") if isinstance(config, dict) else []
    if not isinstance(raw, (list, tuple, set)):
        return set()
    return {str(item).strip() for item in raw if str(item or "").strip()}


def _ha_user_has_dashboard_access(user: Any, settings: Any) -> bool:
    user_id = _ha_user_id(user)
    if not user_id:
        return False
    if bool(getattr(user, "system_generated", False)):
        return False
    if not _ha_user_is_active(user):
        return False
    if _ha_user_is_admin(user):
        return True
    return user_id in _dashboard_allowed_user_ids(settings)


def _request_can_access_dashboard(hass: HomeAssistant, request: web.Request) -> bool:
    root = hass.data.get(DOMAIN, {}) or {}
    settings = root.get("settings_store") if isinstance(root, dict) else None
    user = _request_hass_user(request)
    if not user:
        session = _request_dashboard_session(hass, request)
        if not session or not session.get("dashboard_access"):
            return False
        if session.get("is_admin"):
            return True
        return str(session.get("user_id") or "").strip() in _dashboard_allowed_user_ids(
            settings
        )
    return _ha_user_has_dashboard_access(user, settings)


def _request_is_admin(hass: HomeAssistant, request: web.Request) -> bool:
    if _ha_user_is_admin(_request_hass_user(request)):
        return True
    session = _request_dashboard_session(hass, request)
    return bool(session and session.get("is_admin"))


def _request_can_manage_dashboard_access(
    request: web.Request, hass: Optional[HomeAssistant] = None
) -> bool:
    if _ha_user_is_admin(_request_hass_user(request)):
        return True
    if hass is None:
        return False
    session = _request_dashboard_session(hass, request)
    return bool(session and session.get("is_admin"))


def _request_self_service_context(
    hass: HomeAssistant,
    request: web.Request,
) -> Optional[Dict[str, Any]]:
    """Return the linked local profile for a non-dashboard HA user."""

    root = hass.data.get(DOMAIN, {}) or {}
    if not isinstance(root, dict):
        return None

    actor_id, actor_name = _request_actor_identity(hass, request, None)
    return _self_service_context_for_actor(
        root,
        ha_user_id=actor_id,
        ha_user_name=actor_name,
    )


def _self_service_context_for_actor(
    root: Dict[str, Any],
    *,
    ha_user_id: str,
    ha_user_name: str,
) -> Optional[Dict[str, Any]]:
    """Return the linked local profile for a constrained dashboard viewer."""

    if not isinstance(root, dict):
        return None

    actor_id = str(ha_user_id or "").strip()
    actor_name = str(ha_user_name or "").strip()
    if not actor_id:
        return None

    linked_id, profile = _linked_registry_user_for_ha_actor(
        root,
        ha_user_id=actor_id,
        ha_user_name=actor_name,
    )
    linked_id = normalize_user_id(linked_id) or str(linked_id or "").strip()
    if not linked_id or not isinstance(profile, dict):
        return None
    if _profile_is_empty_reserved(profile):
        return None
    if str(profile.get("status") or "").strip().lower() == "deleted":
        return None

    return {
        "user_id": linked_id,
        "profile": profile,
        "ha_user_id": actor_id,
        "ha_user_name": actor_name,
    }


def _effective_self_service_context(
    hass: HomeAssistant,
    request: web.Request,
    root: Dict[str, Any],
    *,
    has_dashboard_access: bool,
    impersonation: Optional[Mapping[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Return constrained profile context for self-service and manager views."""

    if not has_dashboard_access:
        return _request_self_service_context(hass, request)

    if impersonation and impersonation.get("active"):
        if bool(impersonation.get("is_admin")):
            return None
        return _self_service_context_for_actor(
            root,
            ha_user_id=str(impersonation.get("user_id") or ""),
            ha_user_name=str(impersonation.get("user_name") or ""),
        )

    if _request_is_admin(hass, request):
        return None

    actor_id, actor_name = _request_actor_identity(hass, request, None)
    return _self_service_context_for_actor(
        root,
        ha_user_id=actor_id,
        ha_user_name=actor_name,
    )


def _request_can_access_self_service(hass: HomeAssistant, request: web.Request) -> bool:
    return _request_self_service_context(hass, request) is not None


async def _async_get_ha_user(hass: HomeAssistant, user_id: Any) -> Any:
    user_id = str(user_id or "").strip()
    if not user_id:
        return None
    try:
        user = hass.auth.async_get_user(user_id)
        if inspect.isawaitable(user):
            user = await user
        return user
    except Exception:
        return None


def _clear_dashboard_impersonation(session: Optional[Dict[str, Any]]) -> None:
    if not isinstance(session, dict):
        return
    for key in (
        "impersonate_user_id",
        "impersonate_user_name",
        "impersonate_is_admin",
    ):
        session.pop(key, None)


async def _dashboard_impersonation_payload(
    hass: HomeAssistant,
    request: web.Request,
    settings: Any,
) -> Dict[str, Any]:
    can_manage = _request_is_admin(hass, request)
    session = _request_dashboard_session(hass, request)
    payload: Dict[str, Any] = {
        "can_manage": bool(can_manage),
        "active": False,
        "user_id": "",
        "user_name": "",
        "is_admin": False,
    }
    if not can_manage or not isinstance(session, dict) or not session.get("is_admin"):
        return payload

    target_id = str(session.get("impersonate_user_id") or "").strip()
    if not target_id:
        return payload

    user = await _async_get_ha_user(hass, target_id)
    if not _ha_user_id(user) or not _ha_user_is_active(user):
        _clear_dashboard_impersonation(session)
        return payload

    payload.update(
        {
            "active": True,
            "user_id": _ha_user_id(user),
            "user_name": _ha_user_name(user),
            "is_admin": _ha_user_is_admin(user),
        }
    )
    return payload


async def _dashboard_access_payload(
    hass: HomeAssistant,
    settings: Any,
    request: web.Request,
) -> Dict[str, Any]:
    user = _request_hass_user(request)
    session = _request_dashboard_session(hass, request) if user is None else None
    current_user_id = _ha_user_id(user) or str((session or {}).get("user_id") or "")
    can_manage = _ha_user_is_admin(user) or bool((session or {}).get("is_admin"))
    allowed = _dashboard_allowed_user_ids(settings)

    users: List[Dict[str, Any]] = []
    if can_manage:
        try:
            ha_users = await hass.auth.async_get_users()
        except Exception:
            ha_users = []
        for item in ha_users or []:
            item_id = _ha_user_id(item)
            if not item_id:
                continue
            if bool(getattr(item, "system_generated", False)):
                continue
            active = bool(getattr(item, "is_active", True))
            admin = _ha_user_is_admin(item)
            allowed_access = active and (admin or item_id in allowed)
            users.append(
                {
                    "id": item_id,
                    "name": _ha_user_name(item),
                    "is_admin": admin,
                    "is_active": active,
                    "allowed": allowed_access,
                    "can_impersonate": active,
                }
            )

    users.sort(key=lambda item: (not bool(item.get("is_admin")), str(item.get("name") or "").lower()))
    impersonation = await _dashboard_impersonation_payload(hass, request, settings)
    return {
        "can_manage": can_manage,
        "current_user_id": current_user_id,
        "current_user_is_admin": can_manage,
        "allowed_user_ids": sorted(allowed),
        "users": users,
        "impersonation": impersonation,
    }

_CALL_TYPE_MAP = {
    "0": "all",
    "1": "dialed",
    "2": "received",
    "3": "missed",
    "4": "forwarded",
    "5": "unknown",
    "all": "all",
    "dialed": "dialed",
    "dialled": "dialed",
    "received": "received",
    "incoming": "received",
    "incoming call": "received",
    "received call": "received",
    "missed": "missed",
    "missed call": "missed",
    "forwarded": "forwarded",
    "unknown": "unknown",
}

_PHONE_SPLIT_RE = re.compile(r"[,;/\\|\n\r]+")

INBOUND_CALL_LABEL_APPROVED_KEY_HOLDER = "Inbound call - access approved (key holder)"
INBOUND_CALL_LABEL_APPROVED = "Inbound call - access approved"
INBOUND_CALL_LABEL_DENIED_TEMPLATE = "Inbound call - access Denied ({number})"


def _json_clone(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value))
    except Exception:
        return value


def _event_timestamp_value(event: Mapping[str, Any]) -> str:
    date_text = _normalize_user_match_value(event.get("Date")) or _normalize_user_match_value(
        event.get("date")
    )
    time_text = _normalize_user_match_value(event.get("Time")) or _normalize_user_match_value(
        event.get("time")
    )
    if date_text and time_text and _TIME_ONLY_TEXT_RE.match(time_text):
        return f"{date_text} {time_text}"

    for key in (
        "timestamp",
        "Timestamp",
        "DateTime",
        "datetime",
        "DateTimeStr",
        "dateTime",
        "EventTime",
        "LogTime",
        "RecordTime",
        "CreateTime",
        "Time",
        "time",
    ):
        text = _normalize_user_match_value(event.get(key))
        if text:
            return text

    if date_text and time_text:
        return f"{date_text} {time_text}"
    return date_text or time_text


def _ingest_history_event(hass: HomeAssistant, event: Dict[str, Any]) -> None:
    if not isinstance(event, dict):
        return

    root = hass.data.get(DOMAIN, {}) or {}
    history = root.get("access_history")
    if history is None or not hasattr(history, "ingest"):
        return

    try:
        limit = access_history_storage_limit(root)
    except Exception:
        limit = DEFAULT_ACCESS_HISTORY_LIMIT
    cutoff = access_history_retention_cutoff(root)

    event_copy = dict(event)

    timestamp = _event_timestamp_value(event_copy)
    if not timestamp:
        timestamp = dt.datetime.utcnow().isoformat() + "Z"
    event_copy.setdefault("timestamp", timestamp)

    event_copy["_t"] = AccessHistory._coerce_timestamp(event_copy.get("_t") or timestamp)

    key = AccessHistory._coerce_key(event_copy.get("_key"))
    if not key:
        parts = [
            event_copy.get("_source") or "call",
            event_copy.get("_device_id") or event_copy.get("entry_id") or "",
            event_copy.get("call_id") or event_copy.get("CallID") or event_copy.get("CallId") or "",
            event_copy.get("timestamp") or "",
        ]
        key = ":".join(str(part) for part in parts if part)
        if not key:
            key = f"call:{time.time()}"
    event_copy["_key"] = key

    if "_device" not in event_copy:
        event_copy["_device"] = event_copy.get("device_name") or ""
    if "_device_id" not in event_copy and event_copy.get("entry_id"):
        event_copy["_device_id"] = event_copy["entry_id"]

    if "_category" not in event_copy:
        event_copy["_category"] = categorize_event(event_copy)

    try:
        changed = history.ingest([event_copy], limit, min_timestamp=cutoff)
        if changed:
            schedule_access_history_persist(hass, root, limit)
    except Exception as err:
        _LOGGER.debug("Failed to ingest aggregated event: %s", err)


def _normalize_call_number(value: Any) -> str:
    if value in (None, ""):
        return ""

    text = str(value).strip()
    if not text:
        return ""

    lowered = text.lower()
    for prefix in ("sip:", "tel:", "callto:"):
        if lowered.startswith(prefix):
            text = text[len(prefix):]
            break

    if "@" in text:
        text = text.split("@", 1)[0]

    # Remove separators that commonly appear in numbers
    cleaned = text.replace(" ", "").replace("-", "").replace("(", "").replace(")", "")
    cleaned = cleaned.replace(".", "")

    if cleaned.startswith("+"):
        digits = "".join(ch for ch in cleaned if ch.isdigit())
        return f"+{digits}" if digits else ""

    digits = "".join(ch for ch in cleaned if ch.isdigit())
    if not digits:
        return ""

    if cleaned.startswith("00") and digits.startswith("00"):
        digits = digits[2:]
        return f"+{digits}" if digits else ""

    return digits


def _digits_only(value: str) -> str:
    return "".join(ch for ch in value if ch.isdigit())


def _numbers_equal(a: str, b: str) -> bool:
    if not a or not b:
        return False
    if a == b:
        return True

    stripped_a = a.lstrip("0")
    stripped_b = b.lstrip("0")
    if stripped_a and stripped_a == stripped_b:
        return True

    if len(a) >= 7 and len(b) >= 7:
        if a.endswith(b) or b.endswith(a):
            return True

    return False


def _profile_phone_values(profile: Dict[str, Any]) -> List[str]:
    raw = profile.get("phone")
    values: List[str] = []

    if isinstance(raw, str):
        parts = [part.strip() for part in _PHONE_SPLIT_RE.split(raw) if part and part.strip()]
        if parts:
            values.extend(parts)
        else:
            cleaned = raw.strip()
            if cleaned:
                values.append(cleaned)
    elif isinstance(raw, (list, tuple, set)):
        for item in raw:
            if item in (None, ""):
                continue
            values.append(str(item).strip())
    elif raw not in (None, ""):
        values.append(str(raw).strip())

    return values


def _build_phone_index(root: Dict[str, Any]) -> List[Dict[str, Any]]:
    store = root.get("users_store")
    if not store:
        return []

    try:
        users = store.all()
    except Exception:
        users = {}

    index: List[Dict[str, Any]] = []
    for ha_id, profile in (users or {}).items():
        if not isinstance(profile, dict):
            continue

        numbers: List[Dict[str, str]] = []
        for candidate in _profile_phone_values(profile):
            normalized = _normalize_call_number(candidate)
            digits = _digits_only(normalized)
            if not digits:
                continue
            numbers.append({
                "raw": candidate,
                "normalized": normalized,
                "digits": digits,
            })

        if not numbers:
            continue

        entry = {
            "ha_id": ha_id,
            "name": str(profile.get("name") or ha_id),
            "key_holder": bool(profile.get("key_holder")),
            "numbers": numbers,
            "profile": _json_clone(profile),
        }
        index.append(entry)

    return index


def _call_entry_id(entry: Dict[str, Any]) -> str:
    for key in ("ID", "Id", "id"):
        value = entry.get(key)
        if value not in (None, ""):
            return str(value)
    return ""


def _call_entry_number(entry: Dict[str, Any]) -> str:
    for key in (
        "Number",
        "number",
        "Num",
        "num",
        "CallNum",
        "Callnum",
        "CallNumber",
        "Phone",
        "RemoteNumber",
        "RemoteNum",
    ):
        value = entry.get(key)
        if value not in (None, ""):
            return str(value)

    fallback = entry.get("Name") or entry.get("RemoteDisplayName")
    if fallback:
        text = str(fallback)
        if any(ch.isdigit() for ch in text):
            return text

    return ""


def _call_entry_type(entry: Dict[str, Any]) -> str:
    for key in ("Type", "type", "CallType", "callType"):
        raw = entry.get(key)
        if raw in (None, ""):
            continue
        if isinstance(raw, (int, float)):
            lowered = str(int(raw))
        else:
            lowered = str(raw).strip().lower()
        if not lowered:
            continue
        mapped = _CALL_TYPE_MAP.get(lowered)
        if mapped:
            return mapped
        if "receive" in lowered or "incoming" in lowered or "inbound" in lowered:
            return "received"
        if "miss" in lowered:
            return "missed"
        if "dial" in lowered:
            return "dialed"
    return ""


def _call_entry_is_received(call_type: str) -> bool:
    if not call_type:
        return False
    lowered = call_type.lower()
    if lowered in ("received", "incoming"):
        return True
    return any(token in lowered for token in ("receive", "incoming", "inbound"))


def _parse_datetime_value(value: Any) -> Optional[dt.datetime]:
    if value in (None, ""):
        return None
    if isinstance(value, dt.datetime):
        return value
    if isinstance(value, (int, float)):
        try:
            return dt.datetime.fromtimestamp(float(value))
        except Exception:
            return None

    text = str(value).strip()
    if not text:
        return None

    try:
        cleaned = text.replace("Z", "+00:00")
        return dt.datetime.fromisoformat(cleaned)
    except Exception:
        pass

    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%d/%m/%Y %H:%M:%S",
        "%d/%m/%Y %H:%M",
    ):
        try:
            return dt.datetime.strptime(text, fmt)
        except ValueError:
            continue

    return None


def _parse_date_value(value: Any) -> Optional[dt.date]:
    if value in (None, ""):
        return None
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return value
    if isinstance(value, dt.datetime):
        return value.date()

    text = str(value).strip()
    if not text:
        return None

    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y"):
        try:
            return dt.datetime.strptime(text, fmt).date()
        except ValueError:
            continue

    return None


def _parse_time_value(value: Any) -> Optional[dt.time]:
    if value in (None, ""):
        return None
    if isinstance(value, dt.time):
        return value
    if isinstance(value, dt.datetime):
        return value.time()

    text = str(value).strip()
    if not text:
        return None

    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            return dt.datetime.strptime(text, fmt).time()
        except ValueError:
            continue

    return None


def _call_entry_timestamp(entry: Dict[str, Any]) -> Optional[dt.datetime]:
    date_raw = entry.get("Date") or entry.get("date")
    time_raw = entry.get("Time") or entry.get("time")

    if date_raw and time_raw:
        combined = _parse_datetime_value(f"{date_raw} {time_raw}")
        if combined:
            return combined

    for key in ("DateTime", "datetime", "DateTimeStr", "dateTime"):
        candidate = _parse_datetime_value(entry.get(key))
        if candidate:
            return candidate

    for key in ("Timestamp", "timestamp", "Ts", "ts"):
        candidate = _parse_datetime_value(entry.get(key))
        if candidate:
            return candidate

    if date_raw and time_raw:
        date_part = _parse_date_value(date_raw)
        time_part = _parse_time_value(time_raw)
        if date_part and time_part:
            return dt.datetime.combine(date_part, time_part)

    if date_raw:
        date_part = _parse_date_value(date_raw)
        if date_part:
            return dt.datetime.combine(date_part, dt.time.min)

    return None


def _match_user_by_number(digits: str, phone_index: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not digits:
        return None

    best: Optional[Dict[str, Any]] = None

    for entry in phone_index:
        numbers = entry.get("numbers") or []
        for candidate in numbers:
            candidate_digits = candidate.get("digits")
            if not candidate_digits:
                continue
            if _numbers_equal(digits, candidate_digits):
                result = {
                    "ha_id": entry.get("ha_id"),
                    "name": entry.get("name"),
                    "key_holder": bool(entry.get("key_holder")),
                    "number": candidate.get("normalized") or candidate_digits,
                    "profile": entry.get("profile"),
                }
                if result["key_holder"]:
                    return result
                if best is None:
                    best = result

    return best


async def _process_inbound_call_webhook(
    hass: HomeAssistant,
    *,
    number_hint: Optional[str] = None,
    lookback_seconds: Optional[Any] = None,
) -> Dict[str, Any]:
    root = hass.data.get(DOMAIN, {}) or {}

    try:
        lookback = int(lookback_seconds) if lookback_seconds is not None else CALL_LOG_LOOKBACK_SECONDS_DEFAULT
    except Exception:
        lookback = CALL_LOG_LOOKBACK_SECONDS_DEFAULT

    if lookback < CALL_LOG_LOOKBACK_MIN_SECONDS:
        lookback = CALL_LOG_LOOKBACK_MIN_SECONDS
    elif lookback > CALL_LOG_LOOKBACK_MAX_SECONDS:
        lookback = CALL_LOG_LOOKBACK_MAX_SECONDS

    phone_index = _build_phone_index(root)

    normalized_hint = _normalize_call_number(number_hint) if number_hint else ""
    hint_digits = _digits_only(normalized_hint)

    now_local = dt.datetime.now()
    now_utc = dt.datetime.now(dt.timezone.utc)

    candidates: List[Dict[str, Any]] = []

    for entry_id, data in root.items():
        if not isinstance(data, dict):
            continue

        api = data.get("api")
        coord = data.get("coordinator")
        if not api or not coord:
            continue

        device_type = str((getattr(coord, "health", {}) or {}).get("device_type") or "").strip().lower()
        if device_type and device_type != "intercom":
            continue

        try:
            log_items = await api.call_log()
        except Exception as err:
            _LOGGER.debug("Failed to fetch call log for %s: %s", entry_id, err)
            continue

        if isinstance(log_items, dict):
            log_items = [log_items]
        if not isinstance(log_items, list):
            continue

        device_name = getattr(coord, "device_name", entry_id)

        for raw in log_items:
            if not isinstance(raw, dict):
                continue

            call_type = _call_entry_type(raw)
            if not _call_entry_is_received(call_type or ""):
                continue

            timestamp = _call_entry_timestamp(raw)
            if not timestamp:
                continue

            if timestamp.tzinfo is None:
                age_seconds = (now_local - timestamp).total_seconds()
            else:
                age_seconds = (now_utc - timestamp.astimezone(dt.timezone.utc)).total_seconds()

            if age_seconds < 0 or age_seconds > lookback:
                continue

            raw_number = _call_entry_number(raw)
            normalized_number = _normalize_call_number(raw_number)
            digits = _digits_only(normalized_number)

            candidate = {
                "entry_id": entry_id,
                "device_name": device_name,
                "call_id": _call_entry_id(raw),
                "timestamp": timestamp,
                "age_seconds": round(age_seconds, 2),
                "raw": _json_clone(raw),
                "call_type": call_type or "received",
                "raw_number": raw_number or "",
                "number": normalized_number,
                "digits": digits,
            }
            candidates.append(candidate)

    if not candidates:
        error = "no recent received calls"
        if number_hint:
            error = f"no recent received calls for {number_hint}"
        return {"ok": False, "error": error, "lookback_seconds": lookback}

    if hint_digits:
        filtered = [c for c in candidates if _numbers_equal(c.get("digits", ""), hint_digits)]
        if filtered:
            candidates = filtered
        else:
            return {
                "ok": False,
                "error": f"no recent received calls matching {normalized_hint or number_hint}",
                "lookback_seconds": lookback,
            }

    candidates.sort(key=lambda item: item.get("timestamp"), reverse=True)
    best = candidates[0]

    match = _match_user_by_number(best.get("digits", ""), phone_index)

    base_number = best.get("number") or best.get("raw_number") or normalized_hint or number_hint
    display_number = match.get("number") if match and match.get("number") else base_number

    if match and match.get("key_holder"):
        result = INBOUND_CALL_RESULT_APPROVED_KEY_HOLDER
        status_label = INBOUND_CALL_LABEL_APPROVED_KEY_HOLDER
    elif match:
        result = INBOUND_CALL_RESULT_APPROVED
        status_label = INBOUND_CALL_LABEL_APPROVED
    else:
        result = INBOUND_CALL_RESULT_DENIED
        denied_display = display_number or "Unknown"
        status_label = INBOUND_CALL_LABEL_DENIED_TEMPLATE.format(number=denied_display)
        display_number = denied_display

    event_payload: Dict[str, Any] = {
        "entry_id": best.get("entry_id"),
        "device_name": best.get("device_name"),
        "call_id": best.get("call_id"),
        "timestamp": best.get("timestamp").isoformat() if best.get("timestamp") else None,
        "call_type": best.get("call_type"),
        "number": display_number or "",
        "raw_number": best.get("raw_number"),
        "digits": best.get("digits"),
        "status": result,
        "status_label": status_label,
        "lookback_seconds": lookback,
        "call": best.get("raw"),
    }

    if match:
        event_payload.update(
            {
                "user_id": match.get("ha_id"),
                "user_name": match.get("name"),
                "key_holder": bool(match.get("key_holder")),
                "user_number": match.get("number"),
                "user_profile": match.get("profile"),
            }
        )
    else:
        event_payload.update({"user_id": None, "user_name": None, "key_holder": False})

    history_event = {
        "timestamp": event_payload.get("timestamp"),
        "Event": status_label,
        "Result": status_label,
        "entry_id": event_payload.get("entry_id"),
        "device_name": event_payload.get("device_name"),
        "call_id": event_payload.get("call_id"),
        "call_type": event_payload.get("call_type"),
        "CallNumber": event_payload.get("number"),
        "raw_number": event_payload.get("raw_number"),
        "digits": event_payload.get("digits"),
        "status": result,
        "status_label": status_label,
        "_source": "inbound_call",
    }
    if event_payload.get("user_name"):
        history_event["User"] = event_payload.get("user_name")
    if event_payload.get("user_id"):
        history_event["UserID"] = event_payload.get("user_id")
    if event_payload.get("key_holder") is not None:
        history_event["key_holder"] = bool(event_payload.get("key_holder"))

    _ingest_history_event(hass, history_event)

    hass.bus.async_fire(EVENT_INBOUND_CALL, event_payload)

    if result == INBOUND_CALL_RESULT_DENIED:
        device_data = root.get(best.get("entry_id")) or {}
        coordinator = device_data.get("coordinator") if isinstance(device_data, dict) else None
        notifier = getattr(coordinator, "_send_alert_notification", None)
        if callable(notifier):
            try:
                await notifier(
                    "any_denied",
                    user_id=display_number or None,
                    summary=status_label,
                    extra={"event": history_event},
                )
            except Exception as err:
                _LOGGER.debug(
                    "Failed to dispatch denied inbound-call notification: %s",
                    err,
                )

    _LOGGER.debug(
        "Inbound call webhook result=%s device=%s number=%s user=%s key_holder=%s",
        result,
        best.get("device_name"),
        display_number or "",
        event_payload.get("user_id"),
        event_payload.get("key_holder"),
    )

    response: Dict[str, Any] = {
        "ok": True,
        "result": result,
        "status_label": status_label,
        "entry_id": best.get("entry_id"),
        "device_name": best.get("device_name"),
        "call_id": best.get("call_id"),
        "timestamp": event_payload.get("timestamp"),
        "call_type": best.get("call_type"),
        "number": display_number or "",
        "raw_number": best.get("raw_number"),
        "digits": best.get("digits"),
        "age_seconds": best.get("age_seconds"),
        "lookback_seconds": lookback,
        "call": best.get("raw"),
        "event": event_payload,
    }

    if match:
        response["user"] = {
            "id": match.get("ha_id"),
            "name": match.get("name"),
            "key_holder": bool(match.get("key_holder")),
            "number": match.get("number"),
        }
    else:
        response["user"] = None

    return response


class AkuvoxInboundCallWebhook(HomeAssistantView):
    url = "/api/akuvox_ac/webhook/inbound_call"
    name = "api:akuvox_ac:webhook_inbound_call"
    requires_auth = False

    async def _handle(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]

        payload: Dict[str, Any] = {}
        if request.can_read_body:
            try:
                payload = await request.json()
            except Exception:
                payload = {}

        number_hint = request.query.get("number") or request.query.get("phone")
        if not number_hint and isinstance(payload, dict):
            number_hint = payload.get("number") or payload.get("phone")

        lookback = (
            request.query.get("within")
            or request.query.get("lookback")
            or request.query.get("within_seconds")
        )
        if lookback is None and isinstance(payload, dict):
            lookback = (
                payload.get("within")
                or payload.get("lookback")
                or payload.get("within_seconds")
            )

        result = await _process_inbound_call_webhook(
            hass,
            number_hint=number_hint,
            lookback_seconds=lookback,
        )

        status = 200 if result.get("ok") else 200
        return web.json_response(result, status=status)

    async def get(self, request: web.Request):
        return await self._handle(request)

    async def post(self, request: web.Request):
        return await self._handle(request)


def _persistent_face_dir(hass: HomeAssistant) -> Path:
    """Compatibility shim for callers expecting the persistent face directory."""

    return face_storage_dir(hass)


def _legacy_face_candidate(hass: HomeAssistant, relative: str) -> Optional[Path]:
    """Return a resolved legacy face path for migration, if it exists."""

    try:
        legacy_root = _legacy_face_dir(hass)
        candidate = (legacy_root / relative).resolve()
        candidate.relative_to(legacy_root)
    except Exception:
        return None
    return candidate

DASHBOARD_ROUTES: Dict[str, str] = {
    "head": "head",
    "head.html": "head",
    "head-mob": "head-mob",
    "head-mob.html": "head-mob",
    "device-edit": "device_edit",
    "device_edit": "device_edit",
    "device_edit.html": "device_edit",
    "device-edit-mob": "device_edit-mob",
    "device_edit-mob": "device_edit-mob",
    "device_edit-mob.html": "device_edit-mob",
    "device-management": "device_management",
    "device_management": "device_management",
    "device_management.html": "device_management",
    "device-management-mob": "device_management-mob",
    "device_management-mob": "device_management-mob",
    "device_management-mob.html": "device_management-mob",
    "face-rec": "face_rec",
    "face_rec": "face_rec",
    "face_rec.html": "face_rec",
    "face-rec-mob": "face_rec-mob",
    "face_rec-mob": "face_rec-mob",
    "face_rec-mob.html": "face_rec-mob",
    "index": "index",
    "index.html": "index",
    "index-mob": "index-mob",
    "index-mob.html": "index-mob",
    "event-history": "event_history",
    "event_history": "event_history",
    "event_history.html": "event_history",
    "event-history-mob": "event_history-mob",
    "event_history-mob": "event_history-mob",
    "event_history-mob.html": "event_history-mob",
    "anpr-history": "anpr_history",
    "anpr_history": "anpr_history",
    "anpr_history.html": "anpr_history",
    "schedules": "schedules",
    "schedules.html": "schedules",
    "schedules-mob": "schedules-mob",
    "schedules-mob.html": "schedules-mob",
    "users": "users",
    "users.html": "users",
    "users-mob": "users-mob",
    "users-mob.html": "users-mob",
    "user-overview": "user_overview",
    "user_overview": "user_overview",
    "user_overview.html": "user_overview",
    "user-overview-mob": "user_overview-mob",
    "user_overview-mob": "user_overview-mob",
    "user_overview-mob.html": "user_overview-mob",
    "temp-user": "temp_user",
    "temp_user": "temp_user",
    "temp_user.html": "temp_user",
    "temp-user-mob": "temp_user-mob",
    "temp_user-mob": "temp_user-mob",
    "temp_user-mob.html": "temp_user-mob",
    "expiry-review": "expiry_review",
    "expiry_review": "expiry_review",
    "expiry_review.html": "expiry_review",
    "settings": "settings",
    "settings.html": "settings",
    "settings-mob": "settings-mob",
    "settings-mob.html": "settings-mob",
    "guest-settings": "guest_settings",
    "guest_settings": "guest_settings",
    "guest_settings.html": "guest_settings",
    "guest-settings-mob": "guest_settings",
    "guest-settings-mob.html": "guest_settings",
    "diagnostics": "diagnostics",
    "diagnostics.html": "diagnostics",
    "diagnostics-mob": "diagnostics-mob",
    "diagnostics-mob.html": "diagnostics-mob",
    "unauthorized": "unauthorized",
    "unauthorized.html": "unauthorized",
    "unauthorized-mob": "unauthorized-mob",
    "unauthorized-mob.html": "unauthorized-mob",
}


def _query_mobile_override(query: Mapping[str, str]) -> Optional[bool]:
    """Return an explicit mobile preference from the request query if present."""

    preference_keys = ("variant", "layout")
    for key in preference_keys:
        try:
            raw = query.get(key)  # type: ignore[arg-type]
        except Exception:
            raw = None
        if not raw:
            continue
        lowered = str(raw).strip().lower()
        if lowered in {"mobile", "mob", "phone", "narrow"}:
            return True
        if lowered in {"desktop", "web", "full", "wide"}:
            return False

    boolish_keys = ("mobile", "is_mobile", "mobile_view")
    for key in boolish_keys:
        if key not in query:  # type: ignore[operator]
            continue
        try:
            raw = query.get(key)  # type: ignore[arg-type]
        except Exception:
            raw = None
        if raw is None:
            return True
        lowered = str(raw).strip().lower()
        if lowered in {"", "1", "true", "t", "yes", "y", "on"}:
            return True
        if lowered in {"0", "false", "f", "no", "n", "off"}:
            return False
        return bool(lowered)

    return None


def _request_prefers_mobile(request: Optional[web.Request]) -> bool:
    """Determine whether the current HTTP request prefers the mobile dashboard."""

    if request is None:
        return False

    try:
        query = request.rel_url.query  # type: ignore[attr-defined]
    except Exception:
        query = None

    if query is not None:
        override = _query_mobile_override(query)
        if override is not None:
            return override

    try:
        user_agent = request.headers.get("User-Agent", "")
    except Exception:
        user_agent = ""

    lowered = user_agent.lower()
    if not lowered:
        return False

    if "mobi" in lowered or "iphone" in lowered or "ipod" in lowered:
        return True
    if "ipad" in lowered or "tablet" in lowered:
        return True
    if "android" in lowered and "windows" not in lowered:
        if "tv" in lowered and "mobile" not in lowered and "tablet" not in lowered:
            pass
        else:
            return True
    if "iemobile" in lowered or "windows phone" in lowered:
        return True
    if "opera mini" in lowered:
        return True

    return False


def _resolve_dashboard_asset(name: str, request: Optional[web.Request]) -> Path:
    """Return the concrete asset path for the requested dashboard slug."""

    base = (name or "").strip()
    if not base:
        raise web.HTTPNotFound()

    if base.endswith(".html"):
        base = base[:-5]

    # The main dashboard is responsive. Keep mobile requests on the same
    # implementation so the phone view cannot drift back to the legacy tables.
    if base in {"index", "index-mob"}:
        return _static_asset("index.html")

    explicit_mobile = base.endswith("-mob")
    prefer_mobile = _request_prefers_mobile(request) if not explicit_mobile else True
    candidates: List[str] = []

    if explicit_mobile:
        candidates.append(f"{base}.html")
        if base[:-4]:
            candidates.append(f"{base[:-4]}.html")
    elif prefer_mobile:
        candidates.extend([f"{base}-mob.html", f"{base}.html"])
    else:
        candidates.extend([f"{base}.html", f"{base}-mob.html"])

    last_error: Optional[Exception] = None
    for candidate in candidates:
        try:
            return _static_asset(candidate)
        except web.HTTPNotFound as err:
            last_error = err
            continue

    if last_error:
        raise last_error

    raise web.HTTPNotFound()


def face_base_url(hass: HomeAssistant, request: Optional[web.Request] = None) -> str:
    """Return the absolute base URL that serves face images."""

    candidates: List[str] = []

    internal_cfg = getattr(hass.config, "internal_url", None)
    if internal_cfg:
        candidates.append(str(internal_cfg))

    try:
        internal_guess = get_url(
            hass,
            allow_internal=True,
            allow_external=False,
            allow_cloud=False,
            prefer_external=False,
        )
        if internal_guess:
            candidates.append(str(internal_guess))
    except Exception:
        pass

    if request is not None:
        try:
            origin = str(request.url.origin())
        except Exception:
            origin = ""
        if origin:
            candidates.append(origin)

    try:
        fallback = get_url(hass, prefer_external=False)
        if fallback:
            candidates.append(str(fallback))
    except Exception:
        pass

    external_cfg = getattr(hass.config, "external_url", None)
    if external_cfg:
        candidates.append(str(external_cfg))

    for base in candidates:
        cleaned = str(base or "").strip().rstrip("/")
        if cleaned:
            return f"{cleaned}{FACE_DATA_PATH}"

    return FACE_DATA_PATH


def face_filename_from_reference(reference: str, user_id: str, default_ext: str = "jpg") -> str:
    """Return a sanitised filename for a face image reference or fallback to <user_id>.ext."""

    candidate = str(reference or "").strip()
    if candidate:
        try:
            parsed = urlsplit(candidate)
            extracted = parsed.path or candidate
        except Exception:
            extracted = candidate
        extracted = unquote(extracted)
        try:
            name = Path(extracted).name
        except Exception:
            name = ""
        cleaned = str(name or "").strip()
        if cleaned:
            suffix = Path(cleaned).suffix
            if not suffix and default_ext:
                cleaned = f"{cleaned}.{default_ext}"
            return cleaned

    fallback = str(user_id or "").strip() or "face"
    if default_ext:
        suffix = Path(fallback).suffix
        if not suffix:
            return f"{fallback}.{default_ext}"
    return fallback


def _static_asset(path: str) -> Path:
    clean = path.strip()
    if not clean or clean.endswith("/"):
        clean = (clean.rstrip("/") + "/index.html") if clean else "index.html"
    candidate = (STATIC_ROOT / clean.lstrip("/")).resolve()
    try:
        candidate.relative_to(STATIC_ROOT.resolve())
    except ValueError:
        raise web.HTTPForbidden()
    if not candidate.is_file():
        raise web.HTTPNotFound()
    return candidate


def _signed_paths_for_request(
    hass: HomeAssistant, request: web.Request
) -> Dict[str, str]:
    refresh_id = request.get(KEY_HASS_REFRESH_TOKEN_ID)
    if not refresh_id:
        return {}

    signed: Dict[str, str] = {}

    for key, path in SIGNED_API_PATHS.items():
        try:
            signed[key] = async_sign_path(
                hass,
                path,
                dt.timedelta(hours=12),
                refresh_token_id=refresh_id,
            )
        except Exception as err:  # pragma: no cover - best effort
            _LOGGER.debug("Failed to sign %s for Akuvox UI: %s", path, err)

    return signed


def _inject_signed_paths(
    html: str, signed: Dict[str, str], *, clear_cache: bool = False
) -> str:
    payload = "{}"
    if signed:
        try:
            payload = json.dumps(signed)
        except Exception:  # pragma: no cover - shouldn't happen
            payload = "{}"
    try:
        api_paths_payload = json.dumps(SIGNED_API_PATHS)
    except Exception:  # pragma: no cover - shouldn't happen
        api_paths_payload = "{}"

    script = (
        "<script>"
        "(function(){"
        "  try {"
        "    const apiPaths = Object.freeze(%s);"
        "    const apiTarget = Object.assign({}, window.AK_AC_API_PATHS || {}, apiPaths);"
        "    window.AK_AC_API_PATHS = apiTarget;"
        "    const incoming = Object.freeze(%s);"
        "    const target = Object.assign({}, window.AK_AC_SIGNED_PATHS || {}, incoming);"
        "    window.AK_AC_SIGNED_PATHS = target;"
        "    try { sessionStorage.removeItem('akuvox_signed_paths'); } catch (err) {}"
        "    try { localStorage.removeItem('akuvox_signed_paths'); } catch (err) {}"
        "    try { sessionStorage.removeItem('akuvox_ll_token'); } catch (err) {}"
        "    try { localStorage.removeItem('akuvox_ll_token'); } catch (err) {}"
        "    try { sessionStorage.removeItem('akuvox_hassTokens'); } catch (err) {}"
        "    try { localStorage.removeItem('akuvox_hassTokens'); } catch (err) {}"
        "  } catch (err) {}"
        "  function akAcWindows(){"
        "    const out = [];"
        "    const add = function(win){ if (win && out.indexOf(win) === -1) out.push(win); };"
        "    try { add(window); } catch (err) {}"
        "    try { if (window.parent && window.parent !== window) add(window.parent); } catch (err) {}"
        "    try { if (window.top && window.top !== window) add(window.top); } catch (err) {}"
        "    try { if (window.opener) add(window.opener); } catch (err) {}"
        "    return out;"
        "  }"
        "  function akAcConnectionCandidates(win){"
        "    const out = [];"
        "    const add = function(value){ if (value && out.indexOf(value) === -1) out.push(value); };"
        "    try { add(win.hassConnection); } catch (err) {}"
        "    try { add(win.__HASS_CONNECTION__); } catch (err) {}"
        "    try {"
        "      const root = win.document && win.document.querySelector && win.document.querySelector('home-assistant');"
        "      const hass = root && (root.hass || root._hass);"
        "      if (hass) { add(hass.connection); add(hass.conn); }"
        "    } catch (err) {}"
        "    return out;"
        "  }"
        "  async function akAcResolveConnection(){"
        "    const wins = akAcWindows();"
        "    for (const win of wins) {"
        "      const candidates = akAcConnectionCandidates(win);"
        "      for (const candidate of candidates) {"
        "        try {"
        "          const resolved = candidate && typeof candidate.then === 'function' ? await candidate : candidate;"
        "          const holders = [resolved, resolved && resolved.conn, resolved && resolved.connection];"
        "          for (const holder of holders) {"
        "            if (holder && typeof holder.sendMessagePromise === 'function') return holder;"
        "          }"
        "        } catch (err) {}"
        "      }"
        "    }"
        "    return null;"
        "  }"
        "  function akAcPathKey(path){"
        "    const paths = window.AK_AC_API_PATHS || {};"
        "    for (const key of Object.keys(paths)) {"
        "      if (paths[key] === path) return key;"
        "    }"
        "    return '';"
        "  }"
        "  function akAcRememberSignedPath(key, value){"
        "    if (!key || !value) return;"
        "    try {"
        "      const target = Object.assign({}, window.AK_AC_SIGNED_PATHS || {});"
        "      target[key] = value;"
        "      window.AK_AC_SIGNED_PATHS = target;"
        "    } catch (err) {}"
        "  }"
        "  window.AK_AC_SIGN_PATH = window.AK_AC_SIGN_PATH || async function(path, expires){"
        "    if (!path || /[?&]authSig=/.test(path)) return path;"
        "    const conn = await akAcResolveConnection();"
        "    if (!conn) return path;"
        "    const response = await conn.sendMessagePromise({"
        "      type: 'auth/sign_path',"
        "      path: path,"
        "      expires: Number(expires || 43200)"
        "    });"
        "    const signed = response && (response.path || response.url || response);"
        "    if (typeof signed === 'string' && signed) {"
        "      akAcRememberSignedPath(akAcPathKey(path), signed);"
        "      return signed;"
        "    }"
        "    return path;"
        "  };"
        "  window.AK_AC_SIGN_URL = window.AK_AC_SIGN_URL || async function(url, expires){"
        "    try {"
        "      if (typeof url !== 'string') return url;"
        "      const parsed = new URL(url, window.location.origin);"
        "      const original = parsed.pathname + parsed.search + parsed.hash;"
        "      parsed.searchParams.delete('authSig');"
        "      const path = parsed.pathname + parsed.search;"
        "      const signed = await window.AK_AC_SIGN_PATH(path, expires);"
        "      return signed || original || url;"
        "    } catch (err) { return url; }"
        "  };"
        "  const nativeFetch = window.AK_AC_NATIVE_FETCH || window.fetch.bind(window);"
        "  window.AK_AC_NATIVE_FETCH = nativeFetch;"
        "  function akAcParseUrl(value){ try { return new URL(typeof value === 'string' ? value : value.url, window.location.origin); } catch (err) { return null; } }"
        "  function akAcJsonBody(options){"
        "    try {"
        "      const body = options && options.body;"
        "      if (!body) return {};"
        "      if (typeof body === 'string') return JSON.parse(body || '{}') || {};"
        "      return body && typeof body === 'object' ? body : {};"
        "    } catch (err) { return {}; }"
        "  }"
        "  function akAcUnsignedPath(parsed){"
        "    const clone = new URL(parsed.href);"
        "    clone.searchParams.delete('authSig');"
        "    clone.searchParams.delete('dashboardToken');"
        "    return clone.pathname + clone.search + clone.hash;"
        "  }"
        "  function akAcSignedPathExpiryMillis(value){"
        "    try {"
        "      const parsed = akAcParseUrl(value);"
        "      const sig = parsed && parsed.searchParams.get('authSig');"
        "      if (!sig) return 0;"
        "      const body = String(sig).split('.')[1] || '';"
        "      const padded = body.replace(/-/g, '+').replace(/_/g, '/') + '='.repeat((4 - body.length %% 4) %% 4);"
        "      const payload = JSON.parse(atob(padded));"
        "      const exp = Number((payload && payload.exp) || 0);"
        "      return exp > 0 ? exp * 1000 : 0;"
        "    } catch (err) { return 0; }"
        "  }"
        "  function akAcSignedPathFresh(value, skewSeconds){"
        "    const exp = akAcSignedPathExpiryMillis(value);"
        "    if (!exp) return true;"
        "    return exp > Date.now() + Number(skewSeconds || 0) * 1000;"
        "  }"
        "  function akAcCacheBustPath(path){"
        "    try {"
        "      const parsed = new URL(path, window.location.origin);"
        "      parsed.searchParams.set('_akts', String(Date.now()));"
        "      return parsed.pathname + parsed.search;"
        "    } catch (err) { return path; }"
        "  }"
        "  function akAcNeedsDashboardSession(pathname){"
        "    return (pathname.indexOf('/api/akuvox_ac/ui/') === 0 && pathname !== '/api/akuvox_ac/ui/session')"
        "      || pathname === '/api/akuvox_ac/guest-admin'"
        "      || pathname.indexOf('/api/akuvox_ac/anpr-history/') === 0;"
        "  }"
        "  function akAcServiceName(pathname){"
        "    const prefix = '/api/services/akuvox_ac/';"
        "    if (pathname.indexOf(prefix) !== 0) return '';"
        "    return decodeURIComponent(pathname.slice(prefix.length) || '');"
        "  }"
        "  async function akAcDashboardToken(){"
        "    const cached = window.AK_AC_DASHBOARD_SESSION || null;"
        "    if (cached && cached.token && Number(cached.expires_at || 0) * 1000 > Date.now() + 30000) return cached.token;"
        "    const paths = window.AK_AC_API_PATHS || {};"
        "    const sessionPath = paths.session || '/api/akuvox_ac/ui/session';"
        "    let signed = await window.AK_AC_SIGN_URL(akAcCacheBustPath(sessionPath), 300);"
        "    if (!signed || !/[?&]authSig=/.test(signed)) throw new Error('authentication required');"
        "    if (!akAcSignedPathFresh(signed, 15)) {"
        "      signed = await window.AK_AC_SIGN_URL(akAcCacheBustPath(sessionPath), 300);"
        "    }"
        "    if (!akAcSignedPathFresh(signed, 15)) throw new Error('authentication signature expired');"
        "    const response = await nativeFetch(signed, { credentials: 'same-origin' });"
        "    if (!response.ok) throw new Error(String(response.status) + ': ' + (await response.text()));"
        "    const payload = await response.json();"
        "    if (!payload || !payload.token) throw new Error('dashboard session unavailable');"
        "    window.AK_AC_DASHBOARD_SESSION = payload;"
        "    return payload.token;"
        "  }"
        "  async function akAcFetchWithDashboardSession(target, init){"
        "    let response = await nativeFetch(target, init);"
        "    if (response && (response.status === 401 || response.status === 403)) {"
        "      try { window.AK_AC_DASHBOARD_SESSION = null; } catch (err) {}"
        "      try {"
        "        const retryHeaders = new Headers((init && init.headers) || {});"
        "        retryHeaders.set('X-Akuvox-Dashboard-Token', await akAcDashboardToken());"
        "        const retryInit = Object.assign({}, init || {}, { headers: retryHeaders, credentials: 'same-origin' });"
        "        response = await nativeFetch(target, retryInit);"
        "      } catch (err) {}"
        "    }"
        "    return response;"
        "  }"
        "  window.AK_AC_GET_DASHBOARD_TOKEN = akAcDashboardToken;"
        "  window.AK_AC_DASHBOARD_FETCH = async function(input, options){"
        "    const parsed = akAcParseUrl(input);"
        "    if (!parsed) return nativeFetch(input, options);"
        "    const method = String((options && options.method) || (input && input.method) || 'GET').toUpperCase();"
        "    const service = akAcServiceName(parsed.pathname);"
        "    const needsDashboardSession = akAcNeedsDashboardSession(parsed.pathname);"
        "    if (!needsDashboardSession && !service) return nativeFetch(input, options);"
        "    const token = await akAcDashboardToken();"
        "    const headers = new Headers((options && options.headers) || (input && input.headers) || {});"
        "    headers.set('X-Akuvox-Dashboard-Token', token);"
        "    headers.delete('Authorization');"
        "    const init = Object.assign({}, options || {}, { headers, credentials: 'same-origin' });"
        "    if (service) {"
        "      const payload = akAcJsonBody(options || {});"
        "      headers.set('Content-Type', 'application/json');"
        "      init.method = 'POST';"
        "      init.body = JSON.stringify({ action: 'call_service', payload: { service: service, data: payload } });"
        "      return akAcFetchWithDashboardSession('/api/akuvox_ac/ui/action', init);"
        "    }"
        "    return akAcFetchWithDashboardSession(akAcUnsignedPath(parsed), init);"
        "  };"
        "  if (!window.AK_AC_FETCH_PATCHED) {"
        "    window.AK_AC_FETCH_PATCHED = true;"
        "    window.fetch = function(input, options){"
        "      const parsed = akAcParseUrl(input);"
        "      if (parsed && (akAcNeedsDashboardSession(parsed.pathname) || akAcServiceName(parsed.pathname))) {"
        "        return window.AK_AC_DASHBOARD_FETCH(input, options || {});"
        "      }"
        "      return nativeFetch(input, options);"
        "    };"
        "  }"
        "%s"
        "})();"
        "</script>"
    ) % (
        api_paths_payload,
        payload,
        (
            "try { window.AK_AC_SIGNED_PATHS = {}; } catch (err) {};"
            "try { sessionStorage.removeItem('akuvox_signed_paths'); } catch (err) {};"
            "try { localStorage.removeItem('akuvox_signed_paths'); } catch (err) {};"
            if clear_cache and not signed
            else ""
        ),
    )

    lowered = html.lower()
    head_index = lowered.find("</head>")
    if head_index != -1:
        return html[:head_index] + script + html[head_index:]

    body_index = lowered.find("<body")
    if body_index != -1:
        insert_at = lowered.find(">", body_index)
        if insert_at != -1:
            insert_at += 1
            return html[:insert_at] + script + html[insert_at:]

    return script + html


def _only_hhmm(v: Optional[str]) -> str:
    if not v or v == "—":
        return "—"
    try:
        value = v.strip()
        if (
            len(value) >= 5
            and value[2] == ":"
            and value[:2].isdigit()
            and value[3:5].isdigit()
        ):
            return value[:5]
        return value
    except Exception:
        return str(v)


def _is_ha_id(value: Any) -> bool:
    return is_ha_id(value)


def _ha_id_from_int(n: int) -> str:
    return ha_id_from_int(n)


_BOOLISH_TRUE = {
    "1",
    "true",
    "t",
    "yes",
    "y",
    "on",
    "enable",
    "enabled",
    "active",
    "present",
    "available",
    "linked",
}

_BOOLISH_FALSE = {
    "0",
    "false",
    "f",
    "no",
    "n",
    "off",
    "disable",
    "disabled",
    "inactive",
    "absent",
    "missing",
    "unlinked",
}

_FACE_FLAG_KEYS = (
    "face_active",
    "faceActive",
    "FaceActive",
    "face",
    "Face",
    "face_status",
    "FaceStatus",
    "faceEnabled",
    "FaceEnabled",
    "face_enable",
    "FaceEnable",
    "faceRecognition",
    "FaceRecognition",
    "has_face",
    "hasFace",
    "HasFace",
    "FaceRegister",
    "FaceRegisterStatus",
    "faceRegister",
    "face_register",
)


def _normalize_boolish(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        lower = value.strip().lower()
        if not lower:
            return None
        if lower in _BOOLISH_TRUE:
            return True
        if lower in _BOOLISH_FALSE:
            return False
    return None


def _face_flag_from_record(record: Mapping[str, Any]) -> Optional[bool]:
    if not isinstance(record, Mapping):
        return None
    for key in _FACE_FLAG_KEYS:
        if key not in record:
            continue
        flag = _normalize_boolish(record.get(key))
        if flag is not None:
            return flag
    return None


def _face_reference_is_remote_url(reference: Any) -> bool:
    if reference in (None, ""):
        return False
    text = str(reference or "").strip()
    if not text:
        return False
    try:
        parsed = urlsplit(text)
    except Exception:
        return False
    return parsed.scheme.lower() in {"http", "https"} and bool(parsed.netloc)


def _user_key(record: Mapping[str, Any]) -> str:
    return str(
        record.get("UserID")
        or record.get("UserId")
        or record.get("ID")
        or record.get("Name")
        or record.get("user_id")
        or ""
    )


def _group_tokens(values: Any) -> set[str]:
    tokens: set[str] = set()
    if isinstance(values, (list, tuple, set)):
        iterable = values
    elif values in (None, ""):
        iterable = []
    else:
        iterable = [values]
    for item in iterable:
        try:
            text = str(item).strip()
        except Exception:
            continue
        if not text:
            continue
        tokens.add(text.lower())
    if not tokens:
        tokens.add("default")
    return tokens


def _groups_overlap(user_groups: Any, device_groups: Any) -> bool:
    return bool(_group_tokens(user_groups) & _group_tokens(device_groups))


def _device_supports_face(record: Mapping[str, Any]) -> bool:
    device_type = str(
        record.get("type")
        or record.get("device_type")
        or ""
    ).strip().lower()
    if not device_type:
        return True
    return device_type == "intercom"


def _device_face_is_active(record: Mapping[str, Any]) -> bool:
    url = str(
        record.get("FaceUrl")
        or record.get("FaceURL")
        or record.get("face_url")
        or ""
    ).strip()

    flag = _face_flag_from_record(record)
    if flag is not None:
        return bool(flag)

    if not url:
        return False

    status = str(
        record.get("face_status")
        or record.get("FaceStatus")
        or record.get("status")
        or record.get("Status")
        or ""
    ).strip().lower()
    if status in ("pending", "0", "false", "inactive", "waiting"):
        return False

    return True


def _device_face_registration_mismatch(record: Mapping[str, Any]) -> bool:
    url = str(
        record.get("FaceUrl")
        or record.get("FaceURL")
        or record.get("face_url")
        or ""
    ).strip()
    if not url:
        return False
    if _face_reference_is_remote_url(url):
        return False
    flag = _face_flag_from_record(record)
    return flag is False


def _evaluate_face_status(
    hass: HomeAssistant,
    user: Mapping[str, Any],
    devices: List[Dict[str, Any]],
    stored_status: str,
) -> str:
    user_id = str(user.get("id") or "").strip()
    if not user_id:
        return "none"

    has_face_asset = _face_image_exists(hass, user_id)
    wants_face = stored_status in {"pending", "active", "error"} or has_face_asset
    if not wants_face:
        return "none"

    user_groups = user.get("groups") or []
    relevant_devices = [
        dev
        for dev in devices
        if dev.get("participate_in_sync", True)
        and _device_supports_face(dev)
        and _groups_overlap(user_groups, dev.get("sync_groups"))
    ]

    if not relevant_devices:
        _LOGGER.debug(
            "Face status user=%s -> active (no face-capable sync devices in user groups=%s)",
            user_id,
            user_groups,
        )
        return "active"

    observed: List[Tuple[Dict[str, Any], Optional[Dict[str, Any]]]] = []
    for dev in relevant_devices:
        record = None
        for candidate in dev.get("_users") or dev.get("users") or []:
            candidate_key = normalize_user_id(_user_key(candidate)) or _user_key(candidate)
            if candidate_key == user_id:
                record = candidate
                break
        if record is not None and _device_face_registration_mismatch(record):
            _LOGGER.debug(
                "Face status user=%s -> error (device=%s register mismatch)",
                user_id,
                dev.get("name") or dev.get("host") or "unknown",
            )
            return "error"
        observed.append((dev, record))

    for dev, record in observed:
        if not dev.get("online", True):
            _LOGGER.debug(
                "Face status user=%s -> pending (device=%s offline)",
                user_id,
                dev.get("name") or dev.get("host") or "unknown",
            )
            return "pending"
        sync_state = str(dev.get("sync_status") or "").strip().lower()
        if record is None:
            _LOGGER.debug(
                "Face status user=%s -> pending (missing record on device=%s)",
                user_id,
                dev.get("name") or dev.get("host") or "unknown",
            )
            return "pending"
        face_active = _device_face_is_active(record)
        if not face_active:
            _LOGGER.debug(
                "Face status user=%s -> pending (device=%s reports face inactive/pending)",
                user_id,
                dev.get("name") or dev.get("host") or "unknown",
            )
            return "pending"
        if sync_state != "in_sync" and stored_status == "pending":
            _LOGGER.debug(
                "Face status user=%s -> pending (device=%s sync_status=%s while stored pending)",
                user_id,
                dev.get("name") or dev.get("host") or "unknown",
                sync_state,
            )
            return "pending"

    _LOGGER.debug("Face status user=%s -> active (all relevant devices report active)", user_id)
    return "active"


async def _refresh_face_statuses(
    hass: HomeAssistant,
    users_store,
    registry_users: List[Dict[str, Any]],
    devices: List[Dict[str, Any]],
    profiles: Mapping[str, Any],
) -> None:
    if not registry_users:
        return

    profile_lookup = profiles or {}
    for entry in registry_users:
        user_id = normalize_user_id(entry.get("id"))
        if not user_id:
            continue
        entry["id"] = user_id

        stored = profile_lookup.get(user_id) or {}
        stored_status = str(stored.get("face_status") or "").strip().lower()
        stored_synced_at = stored.get("face_synced_at")
        stored_retry_after = stored.get("face_retry_after")

        desired_status = _evaluate_face_status(hass, entry, devices, stored_status)

        if desired_status == "active":
            if stored_status != "active" or not stored_synced_at:
                desired_synced_at = _now_iso()
            else:
                desired_synced_at = stored_synced_at
        else:
            desired_synced_at = None

        entry["face_status"] = desired_status if desired_status != "none" else ""
        entry["face_active"] = desired_status == "active"
        if desired_synced_at:
            entry["face_synced_at"] = desired_synced_at
        else:
            entry.pop("face_synced_at", None)

        if not users_store:
            continue

        status_for_store = desired_status if desired_status in {"pending", "active", "error"} else ""
        stored_status_norm = stored_status if stored_status else ""
        stored_errors = stored.get("face_error_count")
        clear_errors = bool(stored_errors) and desired_status == "active"
        clear_retry_after = bool(stored_retry_after) and desired_status == "active"

        if (
            status_for_store != stored_status_norm
            or desired_synced_at != stored_synced_at
            or clear_errors
            or clear_retry_after
        ):
            try:
                await users_store.upsert_profile(
                    user_id,
                    face_status=status_for_store,
                    face_synced_at=desired_synced_at or "",
                    face_error_count=0 if clear_errors else None,
                    face_retry_after="" if clear_retry_after else None,
                )
                updated = dict(stored)
                if status_for_store:
                    updated["face_status"] = status_for_store
                else:
                    updated.pop("face_status", None)
                if desired_synced_at:
                    updated["face_synced_at"] = desired_synced_at
                else:
                    updated.pop("face_synced_at", None)
                if clear_errors:
                    updated.pop("face_error_count", None)
                if clear_retry_after:
                    updated.pop("face_retry_after", None)
                profile_lookup[user_id] = updated
            except Exception:
                pass
def _context_user_name(hass: HomeAssistant, context) -> str:
    """Return a friendly name for the user behind an HTTP/service call."""

    default = "HA User"
    if context is None:
        return default

    user_id = getattr(context, "user_id", None)
    if not user_id:
        return default

    try:
        user = hass.auth.async_get_user(user_id)
        if user:
            if user.name:
                return user.name
            if user.id:
                return user.id
    except Exception:
        return default

    return default


def _context_user_identity(hass: HomeAssistant, context) -> Tuple[str, str]:
    """Return the Home Assistant user id/name behind a service/http context."""

    default = "HA User"
    if context is None:
        return "", default

    user_id = str(getattr(context, "user_id", "") or "").strip()
    if not user_id:
        return "", default

    try:
        user = hass.auth.async_get_user(user_id)
        if user:
            name = str(
                getattr(user, "name", "")
                or getattr(user, "username", "")
                or getattr(user, "email", "")
                or ""
            ).strip()
            return user_id, name or str(getattr(user, "id", "") or user_id).strip() or default
    except Exception:
        pass

    return user_id, user_id or default


def _request_actor_identity(
    hass: HomeAssistant,
    request: web.Request,
    context: Any = None,
) -> Tuple[str, str]:
    """Return the HA user id/name for a dashboard request or session token."""

    user = _request_hass_user(request)
    if user:
        return _ha_user_id(user), _ha_user_name(user)

    session = _request_dashboard_session(hass, request)
    if session:
        user_id = str(session.get("user_id") or "").strip()
        user_name = str(session.get("user_name") or "").strip()
        if user_id or user_name:
            return user_id, user_name or user_id or "HA User"

    return _context_user_identity(hass, context)


async def _home_assistant_users_payload(hass: HomeAssistant) -> List[Dict[str, Any]]:
    """Return Home Assistant users suitable for local-user linking."""

    try:
        ha_users = await hass.auth.async_get_users()
    except Exception:
        return []

    users: List[Dict[str, Any]] = []
    for item in ha_users or []:
        item_id = _ha_user_id(item)
        if not item_id:
            continue
        if bool(getattr(item, "system_generated", False)):
            continue
        users.append(
            {
                "id": item_id,
                "name": _ha_user_name(item),
                "is_admin": _ha_user_is_admin(item),
                "is_active": bool(getattr(item, "is_active", True)),
            }
        )
    users.sort(key=lambda item: str(item.get("name") or "").lower())
    return users


def _linked_registry_user_for_ha_actor(
    root: Dict[str, Any],
    *,
    ha_user_id: str,
    ha_user_name: str,
) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
    """Find the local Akuvox profile linked to a Home Assistant user."""

    users_store = root.get("users_store") if isinstance(root, dict) else None
    try:
        registry = users_store.all() if users_store and hasattr(users_store, "all") else {}
    except Exception:
        registry = {}
    if not isinstance(registry, dict):
        return None, None

    wanted_id = str(ha_user_id or "").strip()
    wanted_id_folded = wanted_id.casefold()
    wanted_name = str(ha_user_name or "").strip().casefold()

    def _values_match(profile: Dict[str, Any]) -> bool:
        ids: List[Any] = [
            profile.get("ha_user_id"),
            profile.get("home_assistant_user_id"),
            profile.get("HomeAssistantUserID"),
        ]
        for key in ("ha_user_ids", "home_assistant_user_ids"):
            raw = profile.get(key)
            if isinstance(raw, (list, tuple, set)):
                ids.extend(raw)
        if wanted_id and any(
            str(value or "").strip().casefold() == wanted_id_folded for value in ids
        ):
            return True

        if wanted_name:
            for key in ("ha_user_name", "home_assistant_user_name", "HomeAssistantUserName"):
                value = str(profile.get(key) or "").strip().casefold()
                if value and value == wanted_name:
                    return True
        return False

    for key, profile in registry.items():
        if not isinstance(profile, dict):
            continue
        if not _values_match(profile):
            continue
        canonical = normalize_user_id(key) or str(key or "").strip()
        if canonical:
            return canonical, profile

    return None, None


async def _async_resolve_ha_user_name(hass: HomeAssistant, user_id: str) -> str:
    """Resolve a Home Assistant user id to a friendly name when possible."""

    user_id = str(user_id or "").strip()
    if not user_id:
        return ""

    try:
        user = hass.auth.async_get_user(user_id)
        if inspect.isawaitable(user):
            user = await user
    except Exception:
        return ""

    if not user:
        return ""

    for attr in ("name", "username", "email", "id"):
        value = getattr(user, attr, None)
        if value not in (None, ""):
            text = str(value).strip()
            if text:
                return text
    return ""


def sanitize_self_service_profile_payload(
    payload: Mapping[str, Any],
    user_id: str,
) -> Dict[str, Any]:
    """Keep only profile fields a linked non-admin user may edit themselves."""

    canonical = normalize_user_id(user_id) or str(user_id or "").strip()
    cleaned: Dict[str, Any] = {"id": canonical}
    if "pin" in payload:
        cleaned["pin"] = validate_pin(payload.get("pin"))
    return cleaned


def self_service_profile_change_labels(
    profile: Mapping[str, Any],
    updates: Mapping[str, Any],
) -> List[str]:
    def _text(value: Any) -> str:
        return str(value or "").strip()

    labels: List[str] = []
    if "pin" in updates and _text(profile.get("pin")) != _text(updates.get("pin")):
        labels.append("PIN")
    return labels


async def async_send_user_profile_change_notification(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    user_id: str,
    actor_name: str = "",
    changes: Optional[Iterable[str]] = None,
) -> None:
    """Notify configured targets when a linked non-admin updates their own profile."""

    settings = root.get("settings_store") if isinstance(root, dict) else None
    if not settings or not hasattr(settings, "targets_for_event"):
        return
    try:
        targets = list(settings.targets_for_event("user_changed", user_id=user_id))
    except Exception as err:
        _LOGGER.debug("Failed to resolve user profile change targets: %s", err)
        return
    if not targets:
        return

    users_store = root.get("users_store") if isinstance(root, dict) else None
    profile: Any = {}
    try:
        if users_store:
            profile = users_store.get(user_id) or {}
    except Exception:
        profile = {}
    if not isinstance(profile, Mapping):
        profile = {}

    name = str(profile.get("name") or user_id).strip()
    changed = [str(item).strip() for item in (changes or []) if str(item).strip()]
    if changed:
        message = f"{name} updated their Akuvox profile ({', '.join(changed)})."
    else:
        message = f"{name} updated their Akuvox profile."
    actor = str(actor_name or "").strip()
    if actor and actor != name:
        message = f"{message} Changed by {actor}."

    service = getattr(hass, "services", None)
    if not service or not hasattr(service, "async_call"):
        return

    data = {
        "event_type": "user_changed",
        "user_id": user_id,
        "user_name": name,
        "changed_by": actor,
        "changes": changed,
    }
    for target in targets:
        try:
            await service.async_call(
                "notify",
                target,
                {
                    "title": "Akuvox: User profile changed",
                    "message": message,
                    "data": data,
                },
                blocking=False,
            )
        except Exception as err:
            _LOGGER.debug("Failed to notify %s about user profile change: %s", target, err)


async def async_apply_self_service_profile_change(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    user_id: str,
    payload: Mapping[str, Any],
    actor_name: str = "",
) -> Tuple[Dict[str, Any], List[str]]:
    """Apply a safe self-service profile edit and queue it for sync."""

    users_store = root.get("users_store") if isinstance(root, dict) else None
    if not users_store:
        raise ValueError("users store unavailable")

    canonical = normalize_user_id(user_id) or str(user_id or "").strip()
    if not canonical:
        raise ValueError("user id is required")

    try:
        existing = users_store.get(canonical) or {}
    except Exception:
        existing = {}
    if not isinstance(existing, Mapping):
        existing = {}

    updates = sanitize_self_service_profile_payload(payload, canonical)
    changes = self_service_profile_change_labels(existing, updates)

    kwargs: Dict[str, Any] = {}
    for key in ("pin",):
        if key in updates:
            kwargs[key] = updates[key]
    if changes:
        kwargs["status"] = "pending"
        kwargs["source"] = "Local"

    if kwargs:
        await users_store.upsert_profile(canonical, **kwargs)

    queue = root.get("sync_queue") if isinstance(root, dict) else None
    if queue and changes:
        try:
            queue.mark_change(None, trigger="self-service profile edit")
        except Exception:
            pass

    if changes:
        await async_send_user_profile_change_notification(
            hass,
            root,
            user_id=canonical,
            actor_name=actor_name,
            changes=changes,
        )

    return updates, changes


def _device_lookup_key(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip()).casefold()


def _device_bucket_matches_lookup(
    entry_id: str,
    bucket: Dict[str, Any],
    coord: Any,
    lookup: str,
) -> bool:
    if not lookup:
        return False

    health = getattr(coord, "health", {}) or {}
    opts = bucket.get("options") if isinstance(bucket.get("options"), dict) else {}
    candidates = [
        entry_id,
        _best_name(coord, bucket),
        getattr(coord, "device_name", ""),
        health.get("name"),
        health.get("device_name"),
        health.get("ip"),
        opts.get("device_name") if isinstance(opts, dict) else "",
        opts.get("name") if isinstance(opts, dict) else "",
    ]
    return any(_device_lookup_key(candidate) == lookup for candidate in candidates)


def _find_device_bucket(
    root: Dict[str, Any],
    *,
    entry_id: Any = None,
    device_name: Any = None,
) -> Tuple[str, Dict[str, Any], Any, Dict[str, Any]]:
    target_entry = str(entry_id or "").strip()
    if target_entry:
        bucket = root.get(target_entry)
        if not isinstance(bucket, dict):
            raise RuntimeError("device entry not found")
        coord = bucket.get("coordinator")
        opts = bucket.get("options") if isinstance(bucket.get("options"), dict) else {}
        return target_entry, bucket, coord, opts

    buckets = list(_iter_device_buckets(root))
    if not buckets:
        raise RuntimeError("no Akuvox devices are configured")

    lookup = _device_lookup_key(device_name)
    if lookup:
        matches = [
            item
            for item in buckets
            if _device_bucket_matches_lookup(item[0], item[1], item[2], lookup)
        ]
        if not matches:
            raise RuntimeError("device_name did not match a configured Akuvox device")
        if len(matches) > 1:
            raise RuntimeError("device_name matched more than one Akuvox device")
        return matches[0]

    if len(buckets) > 1:
        raise RuntimeError(
            "entry_id or device_name is required when more than one device is configured"
        )
    return buckets[0]


async def async_open_gate(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    entry_id: Any = None,
    device_name: Any = None,
    relay_number: Any = None,
    delay: Any = None,
    triggered_by_id: str = "",
    triggered_by_name: str = "",
    event_label: str = "",
    event_metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Trigger a configured Akuvox door relay and publish a local access event."""

    if not isinstance(root, dict):
        raise RuntimeError("Akuvox integration is not ready")

    target_entry, bucket, coord, opts = _find_device_bucket(
        root,
        entry_id=entry_id,
        device_name=device_name,
    )
    if not isinstance(bucket, dict):
        raise RuntimeError("device entry not found")
    api = bucket.get("api")
    coord = bucket.get("coordinator")
    if not api or not hasattr(api, "trigger_relay"):
        raise RuntimeError("device API is not ready")
    if not coord:
        raise RuntimeError("device coordinator is not ready")

    health = getattr(coord, "health", {}) or {}
    device_type = str(health.get("device_type") or "").strip()
    roles = _device_relay_roles(opts if isinstance(opts, dict) else {}, device_type)
    if relay_number in (None, ""):
        relay_digits = door_relays(roles)
        relay_number = relay_digits[0] if relay_digits else "1"

    try:
        relay_digit = int(str(relay_number).strip())
    except Exception as err:
        raise RuntimeError("relay must be 1 or 2") from err
    if relay_digit not in (1, 2):
        raise RuntimeError("relay must be 1 or 2")

    relay_delay = delay if delay not in (None, "") else None
    if relay_delay is None:
        relay_delay = 20
        get_delay = getattr(api, "get_relay_delay", None)
        if callable(get_delay):
            try:
                configured_delay = await get_delay(relay_digit)
            except Exception as err:
                _LOGGER.debug("Unable to read relay %s delay: %s", relay_digit, err)
                configured_delay = None
            if configured_delay not in (None, ""):
                relay_delay = configured_delay

    result = await api.trigger_relay(relay_digit, delay=relay_delay)

    actor_id = str(triggered_by_id or "").strip()
    actor_name = str(triggered_by_name or "").strip() or actor_id or "HA User"
    if actor_id and actor_name == actor_id:
        resolved_actor_name = await _async_resolve_ha_user_name(hass, actor_id)
        if resolved_actor_name:
            actor_name = resolved_actor_name

    linked_user_id, linked_profile = _linked_registry_user_for_ha_actor(
        root,
        ha_user_id=actor_id,
        ha_user_name=actor_name,
    )
    linked_name = ""
    if isinstance(linked_profile, dict):
        linked_name = str(linked_profile.get("name") or "").strip()
    display_actor = linked_name or actor_name or actor_id or "HA User"

    now = dt_util.now().replace(microsecond=0)
    timestamp = now.isoformat()
    device_name = _best_name(coord, bucket)
    title = str(event_label or "").strip() or f"Opened with Home Assistant by {display_actor}"
    event: Dict[str, Any] = {
        "_source": "home_assistant",
        "_category": "access",
        "_device": device_name,
        "_device_id": target_entry,
        "_key": f"home-assistant-open:{target_entry}:{actor_id or actor_name}:{now.timestamp()}",
        "entry_id": target_entry,
        "timestamp": timestamp,
        "DateTime": timestamp,
        "Date": now.date().isoformat(),
        "Time": now.strftime("%H:%M:%S"),
        "Device": device_name,
        "DeviceName": device_name,
        "Event": title,
        "Description": title,
        "Type": "Home Assistant",
        "AccessMethod": "Home Assistant",
        "AccessType": "Home Assistant",
        "Result": "Access Granted",
        "AccessResult": "Access Granted",
        "Status": "Access Granted",
        "Relay": str(relay_digit),
        "RelayDelay": str(relay_delay),
        "RelayDelaySeconds": relay_delay,
        "HomeAssistantUserID": actor_id,
        "HomeAssistantUserName": actor_name,
        "TriggeredBy": display_actor,
        "User": display_actor,
        "UserName": display_actor,
        "Name": display_actor,
    }
    if linked_user_id:
        event["UserID"] = linked_user_id
        event["LinkedUserID"] = linked_user_id
        if linked_name:
            event["LinkedUserName"] = linked_name
    if isinstance(event_metadata, dict):
        event.update(event_metadata)

    _ingest_history_event(hass, event)
    try:
        await coord.async_handle_manual_event(dict(event))
    except Exception as err:
        _LOGGER.debug("Open-gate manual event handling failed: %s", err)

    return {
        "ok": True,
        "entry_id": target_entry,
        "relay": relay_digit,
        "delay": relay_delay,
        "triggered_by": display_actor,
        "ha_user_id": actor_id,
        "ha_user_name": actor_name,
        "linked_user_id": linked_user_id,
        "event": event,
        "device_response": result,
    }


def _flag_rebooting(coord, *, triggered_by: str, duration: float = 300.0) -> None:
    """Mirror the reboot status tracking used by the service helper."""

    try:
        coord.health["status"] = "rebooting"
        coord.health["online"] = False
        coord.health["rebooting_until"] = time.time() + duration
        coord.health["last_error"] = None
    except Exception:
        pass

    try:
        coord._append_event(f"Device Rebooted by - {triggered_by}")  # type: ignore[attr-defined]
    except Exception:
        pass


async def _reboot_devices_direct(
    root: Dict[str, Any], *, entry_id: Optional[str], triggered_by: str
) -> bool:
    """Best-effort reboot helper used when the HA service call fails."""

    manager = root.get("sync_manager")
    targets: List[Any] = []

    if entry_id:
        data = root.get(entry_id) or {}
        coord = data.get("coordinator")
        api = data.get("api")
        if coord and api:
            targets.append((coord, api))
        else:
            raise RuntimeError("Device not available for reboot")
    elif manager:
        for _entry_id, coord, api, *_ in manager._devices():
            if coord and api:
                targets.append((coord, api))

    if not targets:
        raise RuntimeError("No devices available to reboot")

    success = False

    for coord, api in targets:
        try:
            await api.system_reboot()
        except Exception as err:
            try:
                coord._append_event(f"Reboot failed: {err}")  # type: ignore[attr-defined]
            except Exception:
                pass
            continue

        success = True
        _flag_rebooting(coord, triggered_by=triggered_by)

        try:
            await coord.async_request_refresh()
        except Exception:
            pass

    if not success:
        raise RuntimeError("Failed to trigger reboot")

    return True


def _normalize_groups(groups: Any) -> List[str]:
    """Return a JSON-serialisable list of group names."""

    if isinstance(groups, list):
        return [str(g) for g in groups]
    if isinstance(groups, (set, tuple)):
        return [str(g) for g in groups]
    if groups in (None, ""):
        return []
    return [str(groups)]


def _best_name(coord, entry_bucket: Dict[str, Any]) -> str:
    # Try a few places for a friendly, stable device name
    for key in ("device_name", "friendly_name", "name"):
        n = getattr(coord, key, None)
        if isinstance(n, str) and n.strip():
            return n.strip()
    try:
        n = coord.health.get("name") or coord.health.get("device_name")
        if isinstance(n, str) and n.strip():
            return n.strip()
    except Exception:
        pass
    try:
        opts = entry_bucket.get("options") or {}
        n = opts.get("device_name") or opts.get("name")
        if isinstance(n, str) and n.strip():
            return n.strip()
    except Exception:
        pass
    try:
        return str(getattr(coord, "name", "")) or "Akuvox Device"
    except Exception:
        return "Akuvox Device"


def _now_iso() -> str:
    return dt.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"


def _now_local_iso() -> str:
    try:
        return dt_util.now().replace(microsecond=0).isoformat()
    except Exception:
        return dt.datetime.now().astimezone().replace(microsecond=0).isoformat()


def _profile_is_empty_reserved(p: Dict[str, Any]) -> bool:
    """True if this looks like a reservation that was never completed."""
    if not isinstance(p, dict):
        return False
    if str(p.get("status", "")).lower() not in ("pending", "reserved"):
        return False
    # no user content
    has_core = any(bool(p.get(k)) for k in ("name", "pin", "phone"))
    if has_core:
        return False
    return True


def _cleanup_stale_reservations(hass: HomeAssistant, max_age_minutes: int = 120) -> int:
    """
    Remove pending empty reservations older than max_age_minutes.
    Returns count removed.
    """
    root = hass.data.get(DOMAIN, {}) or {}
    us = root.get("users_store")
    if not us:
        return 0
    try:
        allu = us.all() or {}
    except Exception:
        return 0

    cutoff = dt.datetime.utcnow() - dt.timedelta(minutes=max_age_minutes)
    to_del: List[str] = []
    for key, prof in allu.items():
        if not _is_ha_id(key):
            continue
        if not _profile_is_empty_reserved(prof):
            continue
        ts = str(prof.get("reserved_at") or "")
        too_old = True
        try:
            if ts:
                tsv = ts.rstrip("Z")
                stamp = dt.datetime.fromisoformat(tsv)
                too_old = stamp < cutoff
        except Exception:
            pass
        if too_old:
            to_del.append(key)

    removed = 0
    for k in to_del:
        try:
            us.data.get("users", {}).pop(k, None)  # type: ignore[attr-defined]
            removed += 1
        except Exception:
            pass
    if removed:
        try:
            hass.async_create_task(us.async_save())  # type: ignore[attr-defined]
        except Exception:
            pass
    return removed


def _parse_reserved_at(value: Any) -> Optional[dt.datetime]:
    if isinstance(value, str) and value:
        try:
            return dt.datetime.fromisoformat(value.rstrip("Z"))
        except Exception:
            return None
    return None


def _select_reusable_reservation(users: Mapping[str, Any]) -> Optional[tuple[str, str]]:
    """Return ``(canonical_id, store_key)`` for the freshest empty reservation."""

    if not isinstance(users, Mapping):
        return None

    best: Optional[tuple[str, str]] = None
    best_stamp: Optional[dt.datetime] = None

    for store_key, profile in users.items():
        if not _profile_is_empty_reserved(profile):
            continue
        canonical = normalize_user_id(store_key)
        if not canonical:
            continue
        stamp: Optional[dt.datetime] = None
        if isinstance(profile, Mapping):
            stamp = _parse_reserved_at(profile.get("reserved_at"))
        if best is None:
            best = (canonical, store_key)
            best_stamp = stamp
            continue
        if stamp and (best_stamp is None or stamp > best_stamp):
            best = (canonical, store_key)
            best_stamp = stamp
            continue
        if best_stamp is None and stamp is None and canonical < best[0]:
            best = (canonical, store_key)

    return best


def _prune_inactive_reservations(
    users: Dict[str, Any],
    *,
    keep_key: Optional[str] = None,
    max_age_minutes: int = RESERVATION_TTL_MINUTES,
) -> bool:
    """Remove abandoned empty reservations.

    Returns True if any entries were removed.
    """

    if not isinstance(users, dict):
        return False

    cutoff = dt.datetime.utcnow() - dt.timedelta(minutes=max_age_minutes)
    changed = False

    for store_key in list(users.keys()):
        if keep_key is not None and store_key == keep_key:
            continue
        profile = users.get(store_key)
        if not _profile_is_empty_reserved(profile):
            continue
        stamp: Optional[dt.datetime] = None
        if isinstance(profile, Mapping):
            stamp = _parse_reserved_at(profile.get("reserved_at"))
        if stamp and stamp >= cutoff:
            continue
        users.pop(store_key, None)
        changed = True

    return changed


_SPECIAL_DEVICE_KEYS = {
    "groups_store",
    "users_store",
    "schedules_store",
    "settings_store",
    "sync_manager",
    "sync_queue",
    "hacs_auto_updater",
    "_ui_registered",
    "_panel_registered",
}


def _iter_device_buckets(root: Dict[str, Any]):
    for entry_id, data in list((root or {}).items()):
        if entry_id in _SPECIAL_DEVICE_KEYS:
            continue
        if not isinstance(data, dict):
            continue
        coord = data.get("coordinator")
        if not coord:
            continue
        opts = data.get("options")
        if not isinstance(opts, dict):
            opts = {}
            data["options"] = opts
        yield entry_id, data, coord, opts


async def _fetch_device_schedule_ids(root: Dict[str, Any]) -> Dict[str, str]:
    """Return cached schedule IDs without issuing device network requests."""
    schedule_ids: Dict[str, str] = {
        "24/7 Access": "1001",
        "No Access": "1002",
    }

    for _, _, coord, _ in _iter_device_buckets(root):
        cached = getattr(coord, "schedule_ids", None)
        if not isinstance(cached, Mapping):
            continue
        for name, schedule_id in cached.items():
            clean_name = str(name or "").strip()
            clean_id = str(schedule_id or "").strip()
            if clean_name and clean_id:
                schedule_ids[clean_name] = clean_id

    users_store = root.get("users_store")
    try:
        profiles = users_store.all() if users_store else {}
    except Exception:
        profiles = {}
    for profile in (profiles or {}).values():
        if not isinstance(profile, Mapping):
            continue
        name = str(profile.get("schedule_name") or "").strip()
        schedule_id = str(profile.get("schedule_id") or "").strip()
        if name and schedule_id:
            schedule_ids.setdefault(name, schedule_id)

    return schedule_ids


def _normalize_user_match_value(value: Any) -> str:
    if value is None:
        return ""
    try:
        text = str(value).strip()
    except Exception:
        return ""
    return text


def _build_user_match_index(users: Dict[str, Any]) -> Dict[str, str]:
    index: Dict[str, str] = {}
    if not isinstance(users, dict):
        return index

    def _add(value: Any, canonical: str) -> None:
        text = _normalize_user_match_value(value)
        if not text:
            return
        index.setdefault(text.lower(), canonical)
        normalized = normalize_user_id(text)
        if normalized:
            index.setdefault(normalized.lower(), canonical)

    for key, profile in users.items():
        canonical = normalize_user_id(key) or _normalize_user_match_value(key)
        if not canonical:
            continue
        _add(canonical, canonical)
        if isinstance(profile, Mapping):
            _add(profile.get("name"), canonical)
            _add(profile.get("device_id"), canonical)
            _add(profile.get("UserID"), canonical)
            _add(profile.get("UserId"), canonical)
            _add(profile.get("ID"), canonical)
            _add(profile.get("card_code"), canonical)
            _add(profile.get("CardCode"), canonical)
            _add(profile.get("ha_user_id"), canonical)
            _add(profile.get("home_assistant_user_id"), canonical)
            _add(profile.get("HomeAssistantUserID"), canonical)
            _add(profile.get("ha_user_name"), canonical)
            _add(profile.get("home_assistant_user_name"), canonical)
            _add(profile.get("HomeAssistantUserName"), canonical)

    return index


def _merge_last_access(root: Dict[str, Any], users: Dict[str, Any]) -> Dict[str, str]:
    match_index = _build_user_match_index(users)
    merged: Dict[str, str] = {}

    for _entry_id, _bucket, coord, _opts in _iter_device_buckets(root):
        storage = getattr(coord, "storage", None)
        data = getattr(storage, "data", {}) if storage else {}
        last_access = data.get("last_access")
        if not isinstance(last_access, dict):
            continue
        for raw_id, timestamp in last_access.items():
            raw_text = _normalize_user_match_value(raw_id)
            if not raw_text:
                continue
            match_id = None
            candidates = (normalize_user_id(raw_text), raw_text)
            for candidate in candidates:
                if not candidate:
                    continue
                match_id = match_index.get(candidate.lower())
                if match_id:
                    break
            if not match_id:
                continue
            timestamp_text = _normalize_user_match_value(timestamp)
            if not timestamp_text:
                continue
            current = merged.get(match_id)
            current_epoch = AccessHistory._coerce_timestamp(current) if current else 0.0
            candidate_epoch = AccessHistory._coerce_timestamp(timestamp_text)
            if candidate_epoch >= current_epoch:
                merged[match_id] = timestamp_text

    return merged


_EVENT_USER_KEYS = (
    "LinkedUserID",
    "linked_user_id",
    "linkedUserId",
    "LinkedUserName",
    "linked_user_name",
    "linkedUserName",
    "UserID",
    "UserId",
    "User",
    "UserName",
    "user_id",
    "user_name",
    "NameID",
    "Name",
    "ID",
    "CardNo",
    "CardNumber",
    "HomeAssistantUserID",
    "home_assistant_user_id",
    "ha_user_id",
    "HomeAssistantUserName",
    "home_assistant_user_name",
    "ha_user_name",
    "TriggeredBy",
    "triggered_by",
)


def _active_registry_user_ids(users: Mapping[str, Any]) -> Set[str]:
    active: Set[str] = set()
    if not isinstance(users, Mapping):
        return active

    for key, profile in users.items():
        canonical = normalize_user_id(key)
        if not canonical:
            continue
        if not isinstance(profile, Mapping):
            continue
        if _profile_is_empty_reserved(profile):
            continue
        if str(profile.get("status") or "").strip().lower() == "deleted":
            continue
        active.add(canonical)
    return active


def _event_viewer_user_id(
    hass: HomeAssistant,
    request: web.Request,
    root: Dict[str, Any],
    self_service: Optional[Dict[str, Any]] = None,
    actor_identity: Optional[Tuple[str, str]] = None,
) -> str:
    if self_service:
        return normalize_user_id(self_service.get("user_id")) or str(
            self_service.get("user_id") or ""
        ).strip()

    if actor_identity:
        actor_id, actor_name = actor_identity
    else:
        actor_id, actor_name = _request_actor_identity(hass, request, None)
    linked_id, _profile = _linked_registry_user_for_ha_actor(
        root,
        ha_user_id=actor_id,
        ha_user_name=actor_name,
    )
    return normalize_user_id(linked_id) or str(linked_id or "").strip()


def _visible_event_user_ids(
    settings: Any,
    viewer_user_id: Any,
    users: Mapping[str, Any],
) -> Set[str]:
    viewer = normalize_user_id(viewer_user_id) or str(viewer_user_id or "").strip()
    if not viewer:
        return set()

    active_ids = _active_registry_user_ids(users)
    if active_ids and viewer not in active_ids:
        return set()

    visible: Set[str] = {viewer}
    if settings and hasattr(settings, "event_visible_user_ids"):
        try:
            configured = settings.event_visible_user_ids(viewer)
        except Exception:
            configured = []
    elif settings and hasattr(settings, "get_event_visibility"):
        try:
            raw = settings.get_event_visibility()
            configured = (raw.get("users") or {}).get(viewer) or []
        except Exception:
            configured = []
    else:
        configured = []

    for item in configured or []:
        canonical = normalize_user_id(item) or str(item or "").strip()
        if canonical:
            visible.add(canonical)

    return visible & active_ids if active_ids else visible


def _event_matches_visible_users(
    event: Dict[str, Any],
    match_index: Mapping[str, str],
    visible_user_ids: Set[str],
) -> bool:
    if not isinstance(event, dict) or not visible_user_ids:
        return False

    for key in _EVENT_USER_KEYS:
        raw_text = _normalize_user_match_value(event.get(key))
        if not raw_text:
            continue

        normalized = normalize_user_id(raw_text)
        if normalized and normalized in visible_user_ids:
            return True

        match_id = match_index.get(raw_text.lower())
        if match_id and match_id in visible_user_ids:
            return True

        if normalized:
            match_id = match_index.get(normalized.lower())
            if match_id and match_id in visible_user_ids:
                return True

    return False


def _filter_events_for_visible_users(
    events: Iterable[Dict[str, Any]],
    users: Mapping[str, Any],
    visible_user_ids: Set[str],
) -> List[Dict[str, Any]]:
    visible = {
        normalize_user_id(item) or str(item or "").strip()
        for item in (visible_user_ids or set())
    }
    visible = {item for item in visible if item}
    if not visible:
        return []

    match_index = _build_user_match_index(dict(users or {}))
    filtered: List[Dict[str, Any]] = []
    for event in events or []:
        if _event_matches_visible_users(event, match_index, visible):
            filtered.append(event)
    return filtered


def _filter_device_events_for_visible_users(
    devices: Iterable[Dict[str, Any]],
    users: Mapping[str, Any],
    visible_user_ids: Set[str],
) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for device in devices or []:
        if not isinstance(device, dict):
            continue
        copy = dict(device)
        copy["events"] = _filter_events_for_visible_users(
            copy.get("events") or [],
            users,
            visible_user_ids,
        )
        out.append(copy)
    return out


def _event_user_option_payload(
    users: Iterable[Dict[str, Any]],
    visible_user_ids: Optional[Set[str]] = None,
) -> List[Dict[str, str]]:
    allowed = None
    if visible_user_ids is not None:
        allowed = {
            normalize_user_id(item) or str(item or "").strip()
            for item in visible_user_ids
        }
        allowed = {item for item in allowed if item}

    out: List[Dict[str, str]] = []
    for user in users or []:
        user_id = normalize_user_id((user or {}).get("id")) or str(
            (user or {}).get("id") or ""
        ).strip()
        if not user_id:
            continue
        if allowed is not None and user_id not in allowed:
            continue
        out.append(
            {
                "id": user_id,
                "name": str((user or {}).get("name") or user_id),
            }
        )
    out.sort(key=lambda item: str(item.get("name") or "").lower())
    return out


def _event_access_payload(
    *,
    can_manage: bool,
    viewer_user_id: str,
    visible_user_ids: Optional[Set[str]],
    registry_users: Iterable[Dict[str, Any]],
) -> Dict[str, Any]:
    users = _event_user_option_payload(registry_users)
    if can_manage:
        visible = {str(user.get("id") or "").strip() for user in users}
    else:
        visible = {
            normalize_user_id(item) or str(item or "").strip()
            for item in (visible_user_ids or set())
        }
    visible = {item for item in visible if item}
    return {
        "can_manage": bool(can_manage),
        "viewer_user_id": viewer_user_id or "",
        "default_user_id": "" if can_manage else (viewer_user_id or ""),
        "visible_user_ids": sorted(visible),
        "users": users if can_manage else _event_user_option_payload(registry_users, visible),
    }


def _settings_event_visibility_payload(
    settings: Any,
    registry_users: Iterable[Dict[str, Any]],
    *,
    can_manage: bool,
) -> Dict[str, Any]:
    rules: Dict[str, List[str]] = {}
    if settings and hasattr(settings, "get_event_visibility"):
        try:
            raw = settings.get_event_visibility()
            raw_rules = raw.get("users") if isinstance(raw, dict) else {}
        except Exception:
            raw_rules = {}
        if isinstance(raw_rules, Mapping):
            for viewer, visible in raw_rules.items():
                viewer_id = normalize_user_id(viewer) or str(viewer or "").strip()
                if not viewer_id:
                    continue
                values: List[str] = []
                for item in visible or []:
                    user_id = normalize_user_id(item) or str(item or "").strip()
                    if user_id and user_id != viewer_id and user_id not in values:
                        values.append(user_id)
                if values:
                    rules[viewer_id] = values

    return {
        "can_manage": bool(can_manage),
        "rules": rules,
        "users": _event_user_option_payload(registry_users),
    }


def _registry_users_payload(users_store: Any) -> List[Dict[str, str]]:
    registry_users: List[Dict[str, str]] = []
    if not users_store:
        return registry_users

    try:
        raw_users = users_store.all() or {}
    except Exception:
        raw_users = {}
    if not isinstance(raw_users, Mapping):
        return registry_users

    for key, prof in raw_users.items():
        canonical = normalize_user_id(key)
        if not canonical:
            continue
        if _profile_is_empty_reserved(prof):
            continue
        status = str((prof or {}).get("status") or "").strip().lower()
        if status == "deleted":
            continue
        name = str((prof or {}).get("name") or canonical)
        registry_users.append({"id": canonical, "name": name})

    registry_users.sort(key=lambda item: item.get("name", "").lower())
    return registry_users


def _event_timestamp_text(event: Dict[str, Any]) -> str:
    timestamp_text = _event_timestamp_value(event)
    if timestamp_text:
        return timestamp_text

    ts_value = AccessHistory._coerce_timestamp(event.get("_t"))
    if ts_value:
        try:
            return dt.datetime.fromtimestamp(ts_value, dt.timezone.utc).isoformat()
        except Exception:
            return _normalize_user_match_value(event.get("_t"))
    return ""


def _merge_last_access_from_events(
    events: Iterable[Dict[str, Any]], users: Dict[str, Any]
) -> Dict[str, str]:
    match_index = _build_user_match_index(users)
    merged: Dict[str, str] = {}

    for event in events or []:
        if not isinstance(event, dict):
            continue

        raw_value = None
        for key in _EVENT_USER_KEYS:
            raw_value = event.get(key)
            if raw_value not in (None, ""):
                break

        raw_text = _normalize_user_match_value(raw_value)
        if isinstance(raw_text, str):
            raw_text = raw_text.strip()
        if not raw_text:
            continue

        match_id = None
        for candidate in (normalize_user_id(raw_text), raw_text):
            if not candidate:
                continue
            match_id = match_index.get(candidate.lower())
            if match_id:
                break

        if not match_id:
            continue

        timestamp_text = _event_timestamp_text(event)
        if not timestamp_text:
            continue

        current = merged.get(match_id)
        current_epoch = AccessHistory._coerce_timestamp(current) if current else 0.0
        candidate_epoch = AccessHistory._coerce_timestamp(timestamp_text)
        if candidate_epoch >= current_epoch:
            merged[match_id] = timestamp_text

    return merged


def _device_relay_roles(opts: Dict[str, Any], device_type: Any) -> Dict[str, str]:
    raw = opts.get(CONF_RELAY_ROLES)
    if not isinstance(raw, dict):
        raw = {
            "relay_a": opts.get("relay_a_role"),
            "relay_b": opts.get("relay_b_role"),
        }
    return normalize_relay_roles(raw, device_type)


def _serialize_devices(root: Dict[str, Any]) -> tuple[List[Dict[str, Any]], bool]:
    devices: List[Dict[str, Any]] = []
    any_alarm = False
    for entry_id, bucket, coord, opts in _iter_device_buckets(root):
        health = getattr(coord, "health", {}) or {}
        device_type_raw = str(health.get("device_type") or "").strip()
        relay_roles = _device_relay_roles(opts, device_type_raw)
        try:
            opts[CONF_RELAY_ROLES] = relay_roles
        except Exception:
            pass

        dev = {
            "entry_id": entry_id,
            "name": _best_name(coord, bucket),
            "type": health.get("device_type"),
            "model": health.get("device_model")
            or opts.get(CONF_DEVICE_MODEL)
            or DEFAULT_DEVICE_MODEL,
            "ip": health.get("ip"),
            "online": health.get("online", True),
            "status": health.get("status"),
            "sync_status": health.get("sync_status", "pending"),
            "last_sync": health.get("last_sync", "—"),
            "last_checked": health.get("last_checked"),
            "events": list(getattr(coord, "events", []) or []),
            "_users": list(getattr(coord, "users", []) or []),
            "users": list(getattr(coord, "users", []) or []),
            "exit_device": bool(opts.get("exit_device", False)),
            "participate_in_sync": bool(opts.get("participate_in_sync", True)),
            "sync_groups": list(opts.get("sync_groups") or ["Default"]),
            "relay_roles": relay_roles,
            CONF_AUTO_REBOOT: normalize_reboot_schedule(opts.get(CONF_AUTO_REBOOT)),
        }
        dev["alarm_capable"] = relay_alarm_capable(relay_roles)
        devices.append(dev)
        if dev["alarm_capable"]:
            any_alarm = True

    return devices, any_alarm


def _serialize_anpr_devices(
    root: Dict[str, Any], *, now: Optional[dt.datetime] = None
) -> List[Dict[str, Any]]:
    """Expose configured ANPR cameras in the same overview list as Akuvox devices."""
    settings = _guest_settings(root)
    if not settings:
        return []
    current = now or dt_util.now()
    devices: List[Dict[str, Any]] = []
    for camera_id, camera in settings.data["anpr_cameras"].items():
        if not isinstance(camera, dict) or not camera.get("enabled"):
            continue
        last_seen = camera.get("last_seen")
        last_seen_at = _parse_datetime_value(last_seen) if last_seen else None
        if last_seen_at and current.tzinfo and last_seen_at.tzinfo is None:
            last_seen_at = last_seen_at.replace(tzinfo=current.tzinfo)
        online = bool(
            last_seen_at
            and (current - last_seen_at).total_seconds() <= 15 * 60
            and (current - last_seen_at).total_seconds() >= -60
        )
        devices.append(
            {
                "id": f"anpr:{camera_id}",
                "type": "ANPR",
                "model": f"{str(camera.get('manufacturer') or 'hikvision').title()} ANPR",
                "name": str(camera.get("display_name") or camera_id),
                "ip": str(camera.get("remote_ip") or ""),
                "online": online,
                "status": "online" if online else "awaiting_event",
                "last_checked": str(last_seen or ""),
            }
        )
    return devices


def _next_health_check_eta(
    root: Dict[str, Any],
    *,
    now: Optional[dt.datetime] = None,
) -> Optional[str]:
    """Return the earliest estimated coordinator health-check time."""
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    else:
        current = current.astimezone(dt.timezone.utc)

    next_checks: List[dt.datetime] = []
    for _, _, coord, _ in _iter_device_buckets(root):
        interval = getattr(coord, "update_interval", None)
        try:
            interval_seconds = max(10.0, float(interval.total_seconds()))
        except Exception:
            interval_seconds = float(DEFAULT_POLL_INTERVAL)

        health = getattr(coord, "health", {}) or {}
        checked_at = _parse_datetime_value(health.get("last_health_check"))
        if checked_at is None:
            candidate = current + dt.timedelta(seconds=interval_seconds)
        else:
            if checked_at.tzinfo is None:
                checked_at = checked_at.replace(tzinfo=dt.timezone.utc)
            else:
                checked_at = checked_at.astimezone(dt.timezone.utc)
            candidate = checked_at + dt.timedelta(seconds=interval_seconds)
            if candidate <= current:
                overdue_seconds = (current - candidate).total_seconds()
                intervals_due = int(overdue_seconds // interval_seconds) + 1
                candidate += dt.timedelta(
                    seconds=interval_seconds * intervals_due
                )
        next_checks.append(candidate)

    if not next_checks:
        return None
    return min(next_checks).replace(microsecond=0).isoformat()


def _apply_face_error_sync_overrides(
    devices: List[Dict[str, Any]],
    registry_users: List[Dict[str, Any]],
) -> None:
    """Flag devices as pending when relevant users have face status errors."""
    if not devices or not registry_users:
        return

    for dev in devices:
        if not dev.get("participate_in_sync", True):
            continue
        if not _device_supports_face(dev):
            continue

        sync_groups = dev.get("sync_groups")
        error_users = 0
        for user in registry_users:
            if str(user.get("face_status") or "").strip().lower() != "error":
                continue
            if not _groups_overlap(user.get("groups"), sync_groups):
                continue
            error_users += 1

        if error_users <= 0:
            continue

        if str(dev.get("sync_status") or "").strip().lower() == "in_sync":
            dev["sync_status"] = "pending"
        dev["face_error_users"] = error_users


# ========================= STATE =========================
class AkuvoxStaticAssets(HomeAssistantView):
    url = "/api/AK_AC/{path:.*}"
    name = "api:akuvox_ac:static"
    requires_auth = False

    async def get(self, request: web.Request, path: str = ""):
        hass: HomeAssistant = request.app["hass"]
        clean = (path or "").lstrip("/")
        is_face_request = clean.lower().startswith("facedata")
        if is_face_request:
            rel = clean[8:].lstrip("/")
            if rel:
                base = _persistent_face_dir(hass)
                candidate = (base / rel).resolve()
                try:
                    candidate.relative_to(base)
                except ValueError:
                    raise web.HTTPForbidden()
                if candidate.is_file():
                    return web.FileResponse(candidate)

                legacy_candidate = _legacy_face_candidate(hass, rel)
                if legacy_candidate and legacy_candidate.is_file():
                    try:
                        base.mkdir(parents=True, exist_ok=True)
                        candidate.write_bytes(legacy_candidate.read_bytes())
                    except Exception:
                        return web.FileResponse(legacy_candidate)
                    else:
                        try:
                            legacy_candidate.unlink()
                        except Exception:
                            pass
                        return web.FileResponse(candidate)

        asset = _static_asset(path)
        if not is_face_request and asset.suffix.lower() == ".html":
            route_key = clean.lower().strip("/")
            if not route_key:
                route_key = "index"
            if route_key.endswith(".html"):
                route_key = route_key[:-5]
            if route_key in DASHBOARD_ROUTES:
                raise web.HTTPFound(f"/akuvox-ac/{route_key}")

        if is_face_request:
            rel = clean[8:].lstrip("/")
            if rel:
                try:
                    dest_dir = _persistent_face_dir(hass)
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    dest = (dest_dir / rel).resolve()
                    dest.relative_to(dest_dir)
                    if not dest.exists():
                        legacy_candidate = _legacy_face_candidate(hass, rel)
                        if legacy_candidate and legacy_candidate.exists():
                            dest.write_bytes(legacy_candidate.read_bytes())
                            try:
                                legacy_candidate.unlink()
                            except Exception:
                                pass
                        elif asset.is_file() and asset != dest:
                            dest.write_bytes(asset.read_bytes())
                except Exception:
                    pass
        return web.FileResponse(asset)


class AkuvoxDashboardView(HomeAssistantView):
    url = "/akuvox-ac/{slug:.*}"
    name = "akuvox_ac:dashboard"
    requires_auth = False

    async def get(self, request: web.Request, slug: str = ""):
        clean = (slug or "").strip().strip("/").lower()
        if not clean:
            clean = "head"

        target = DASHBOARD_ROUTES.get(clean)
        if not target and clean.endswith(".html"):
            target = DASHBOARD_ROUTES.get(clean[:-5])

        if not target:
            raise web.HTTPNotFound()

        hass: HomeAssistant = request.app["hass"]
        # The settings page is only a static shell. Its data and every mutation
        # are protected by AkuvoxGuestAdmin using the admin dashboard session.
        # The shell is loaded in an HA iframe whose asset request may not carry
        # the HA user object, so gating the HTML request here breaks admins.
        settings_user = _request_hass_user(request)
        if target == "guest_settings" and settings_user is not None and not _request_can_manage_dashboard_access(request, hass):
            target = "unauthorized-mob" if _request_prefers_mobile(request) else "unauthorized"
        if target not in ("unauthorized", "unauthorized-mob") and _request_hass_user(request) is not None:
            if not _request_can_access_dashboard(hass, request):
                if _request_can_access_self_service(hass, request):
                    if target in ("event_history", "event_history-mob"):
                        pass
                    else:
                        target = "users-mob" if target.endswith("-mob") or _request_prefers_mobile(request) else "users"
                else:
                    target = "unauthorized-mob" if target.endswith("-mob") else "unauthorized"

        asset = _resolve_dashboard_asset(target, request)
        requested_mobile = target.endswith("-mob") or _request_prefers_mobile(request)
        variant = "mobile" if requested_mobile else "desktop"
        if asset.suffix.lower() == ".html":
            signed = _signed_paths_for_request(hass, request)
            try:
                html = await hass.async_add_executor_job(
                    partial(asset.read_text, encoding="utf-8")
                )
            except Exception:
                html = await hass.async_add_executor_job(asset.read_text)
            html = _inject_signed_paths(html, signed)
            response = web.Response(text=html, content_type="text/html")
            response.headers["X-AK-AC-Variant"] = variant
            response.headers["Cache-Control"] = "no-store"
            return response

        return web.FileResponse(asset, headers={"X-AK-AC-Variant": variant})


def _redact_restricted_dashboard_response(response: Dict[str, Any]) -> None:
    """Fail closed if state assembly fails for a restricted dashboard user."""
    for key in ("registry_users", "home_assistant_users", "devices", "access_events"):
        response[key] = []
    for key in ("schedules", "schedule_ids"):
        response[key] = {}
    for key in ("groups", "all_groups"):
        response[key] = []
    response["capabilities"] = {"alarm_relay": False}
    response["guest_controls"] = []
    event_access = response.get("event_access")
    if isinstance(event_access, dict):
        event_access.update(
            {
                "can_manage": False,
                "viewer_user_id": "",
                "default_user_id": "",
                "visible_user_ids": [],
                "users": [],
            }
        )
    kpis = response.get("kpis")
    if isinstance(kpis, dict):
        for key in ("users", "devices", "pending"):
            kpis[key] = 0
        for key in (
            "events_last_sync",
            "next_sync_eta",
            "next_health_check_eta",
            "auto_sync_time",
        ):
            kpis[key] = None
        kpis["next_sync"] = "—"
    response["dashboard_access"] = {"can_manage": False, "self_service": True}
    response["impersonation"] = {
        "can_manage": False,
        "active": False,
        "user_id": "",
        "user_name": "",
        "is_admin": False,
    }


class AkuvoxUIView(HomeAssistantView):
    url = "/api/akuvox_ac/ui/state"
    name = "api:akuvox_ac:ui_state"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        has_dashboard_access = _request_can_access_dashboard(hass, request)
        self_service = None if has_dashboard_access else _request_self_service_context(hass, request)
        if not has_dashboard_access and not self_service:
            return _dashboard_access_denied_response()
        root = hass.data.get(DOMAIN, {}) or {}

        try:
            _cleanup_stale_reservations(hass, max_age_minutes=RESERVATION_TTL_MINUTES)
        except Exception as err:
            _LOGGER.debug("Reservation cleanup failed: %s", err)

        response: Dict[str, Any] = {
            "kpis": {
                "devices": 0,
                "users": 0,
                "pending": 0,
                "next_sync": "—",
                "events_last_sync": None,
                "auto_sync_time": None,
                "next_sync_eta": None,
                "next_health_check_eta": None,
                "version": INTEGRATION_VERSION_LABEL,
                "version_raw": INTEGRATION_VERSION,
            },
            "devices": [],
            "access_events": [],
            "access_event_limit": DEFAULT_ACCESS_HISTORY_LIMIT,
            "registry_users": [],
            "home_assistant_users": [],
            "schedules": {},
            "schedule_ids": {},
            "groups": [],
            "all_groups": [],
            "capabilities": {"alarm_relay": False},
            "hacs_auto_update": {},
            "credential_prompts": {
                "code": True,
                "token": True,
                "anpr": False,
                "face": True,
                "phone": True,
            },
            "dashboard_access": {
                "can_manage": has_dashboard_access and _request_is_admin(hass, request),
                "self_service": bool(self_service),
                "self_user_id": (self_service or {}).get("user_id") if self_service else "",
            },
            "event_access": {
                "can_manage": has_dashboard_access and _request_is_admin(hass, request),
                "viewer_user_id": "",
                "default_user_id": "",
                "visible_user_ids": [],
                "users": [],
            },
            "impersonation": {
                "can_manage": has_dashboard_access and _request_is_admin(hass, request),
                "active": False,
                "user_id": "",
                "user_name": "",
                "is_admin": False,
            },
        }

        kpis: Dict[str, Any] = response["kpis"]
        restricted_view = bool(self_service) or (
            has_dashboard_access and not _request_is_admin(hass, request)
        )

        try:
            updater = root.get("hacs_auto_updater")
            if updater and hasattr(updater, "status"):
                try:
                    response["hacs_auto_update"] = updater.status()
                except Exception:
                    pass
            else:
                hacs_settings = root.get("settings_store")
                if hacs_settings and hasattr(hacs_settings, "get_hacs_auto_update"):
                    try:
                        response["hacs_auto_update"] = (
                            hacs_settings.get_hacs_auto_update()
                        )
                    except Exception:
                        pass

            devices_serialized, any_alarm = _serialize_devices(root)
            anpr_devices = _serialize_anpr_devices(root)
            devices = devices_serialized + anpr_devices
            response["devices"] = devices
            response["capabilities"] = {"alarm_relay": any_alarm}

            kpis["devices"] = len(devices)
            kpis["next_health_check_eta"] = _next_health_check_eta(root)
            queue_active = bool(getattr(root.get("sync_queue"), "_active", False))
            kpis["pending"] = sum(
                1
                for d in devices_serialized
                if d.get("sync_status") != "in_sync" and d.get("online", True)
            )
            kpis["sync_active"] = queue_active or any(
                d.get("online", True) and d.get("sync_status") == "in_progress"
                for d in devices_serialized
            )

            us = root.get("users_store")
            if us:
                try:
                    profiles = us.all() or {}
                except Exception:
                    profiles = {}
                kpis["users"] = sum(
                    1
                    for key, prof in profiles.items()
                    if normalize_user_id(key) and not _profile_is_empty_reserved(prof)
                )

            settings_store = root.get("settings_store")
            impersonation = await _dashboard_impersonation_payload(
                hass,
                request,
                settings_store,
            )
            response["impersonation"] = impersonation
            self_service = _effective_self_service_context(
                hass,
                request,
                root,
                has_dashboard_access=has_dashboard_access,
                impersonation=impersonation,
            )
            restricted_view = restricted_view or bool(self_service) or (
                has_dashboard_access
                and (
                    not _request_is_admin(hass, request)
                    or (
                        bool(impersonation.get("active"))
                        and not bool(impersonation.get("is_admin"))
                    )
                )
            )
            if has_dashboard_access:
                try:
                    response["dashboard_access"] = await _dashboard_access_payload(
                        hass,
                        settings_store,
                        request,
                    )
                    response["dashboard_access"]["self_service"] = bool(restricted_view)
                    if restricted_view:
                        response["dashboard_access"]["can_manage"] = False
                        response["dashboard_access"]["self_user_id"] = (
                            str((self_service or {}).get("user_id") or "")
                        )
                        response["dashboard_access"]["current_user_id"] = str(
                            (self_service or {}).get("ha_user_id")
                            or impersonation.get("user_id")
                            or ""
                        )
                        response["dashboard_access"]["current_user_name"] = str(
                            (self_service or {}).get("ha_user_name")
                            or impersonation.get("user_name")
                            or ""
                        )
                except Exception:
                    response["dashboard_access"]["impersonation"] = impersonation

            try:
                access_limit = (
                    settings_store.get_access_history_limit()
                    if settings_store and hasattr(settings_store, "get_access_history_limit")
                    else DEFAULT_ACCESS_HISTORY_LIMIT
                )
            except Exception:
                access_limit = DEFAULT_ACCESS_HISTORY_LIMIT

            history = root.get("access_history")
            aggregated_events: List[Dict[str, Any]] = []
            if history and hasattr(history, "snapshot"):
                try:
                    cutoff = access_history_retention_cutoff(root)
                    aggregated_events = history.snapshot(access_limit, min_timestamp=cutoff)
                except Exception:
                    aggregated_events = []
            response["access_event_limit"] = access_limit

            last_event_epoch = 0.0

            def _consider_event_timestamp(event: Optional[Dict[str, Any]]) -> None:
                nonlocal last_event_epoch
                if not isinstance(event, dict):
                    return
                ts_value = AccessHistory._coerce_timestamp(event.get("_t"))
                if not ts_value:
                    ts_value = AccessHistory._coerce_timestamp(_event_timestamp_value(event))
                if ts_value and ts_value > last_event_epoch:
                    last_event_epoch = ts_value

            for item in aggregated_events:
                _consider_event_timestamp(item)

            for device in devices:
                for event in device.get("events", []) or []:
                    _consider_event_timestamp(event)

            if last_event_epoch:
                try:
                    kpis["events_last_sync"] = dt.datetime.fromtimestamp(
                        last_event_epoch, dt.timezone.utc
                    ).isoformat()
                except Exception:
                    kpis["events_last_sync"] = last_event_epoch

            mgr = root.get("sync_manager")
            if queue_active:
                kpis["next_sync"] = "Syncing…"
            elif mgr:
                try:
                    kpis["next_sync"] = _only_hhmm(mgr.get_next_sync_text())
                except Exception:
                    pass
            sq = root.get("sync_queue")
            if not queue_active and getattr(sq, "next_sync_eta", None):
                try:
                    kpis["next_sync_eta"] = getattr(sq, "next_sync_eta").isoformat()
                except Exception:
                    pass
            settings = root.get("settings_store")
            if settings:
                try:
                    kpis["auto_sync_time"] = settings.get_auto_sync_time()
                    kpis["auto_reboot"] = settings.get_auto_reboot()
                except Exception:
                    pass
                try:
                    response["credential_prompts"] = settings.get_credential_prompts()
                except Exception:
                    pass

            registry_users: List[Dict[str, Any]] = []
            all_users: Dict[str, Any] = {}
            response["home_assistant_users"] = await _home_assistant_users_payload(hass)
            if us:
                try:
                    all_users = us.all() or {}
                except Exception:
                    all_users = {}
                today = dt.date.today()
                for key, prof in all_users.items():
                    canonical = normalize_user_id(key)
                    if not canonical or _profile_is_empty_reserved(prof):
                        continue
                    if str(prof.get("status") or "").strip().lower() == "deleted":
                        continue
                    groups = _normalize_groups(prof.get("groups"))
                    face_status = str(prof.get("face_status") or "").strip().lower()
                    face_synced_at = prof.get("face_synced_at")
                    access_start = _parse_access_date(prof.get("access_start"))
                    access_end = _parse_access_date(prof.get("access_end"))
                    registry_users.append(
                        {
                            "id": canonical,
                            "name": (prof.get("name") or canonical),
                            "groups": groups,
                            "pin": prof.get("pin") or "",
                            "face_url": prof.get("face_url") or "",
                            "face_status": face_status,
                            "face_synced_at": face_synced_at,
                            "face_active": face_status == "active"
                            or _face_image_exists(hass, canonical),
                            "face_error_count": int(prof.get("face_error_count") or 0),
                            "phone": prof.get("phone") or "",
                            "status": prof.get("status") or "active",
                            "schedule_name": prof.get("schedule_name")
                            or "24/7 Access",
                            "schedule_id": prof.get("schedule_id") or "",
                            "paused": bool(prof.get("paused")),
                            "paused_schedule_id": prof.get("paused_schedule_id") or "",
                            "paused_schedule_name": prof.get("paused_schedule_name") or "",
                            "key_holder": bool(prof.get("key_holder", False)),
                            "pedestrian_access": prof.get("pedestrian_access"),
                            "access_level": prof.get("access_level") or "",
                            "access_start": access_start.isoformat() if access_start else "",
                            "access_end": access_end.isoformat() if access_end else "",
                            "access_expired": bool(access_end and access_end < today),
                            "access_in_future": bool(access_start and access_start > today),
                            "temporary": bool(prof.get("temporary")),
                            "temporary_one_time": bool(prof.get("temporary_one_time")),
                            "temporary_expires_at": prof.get("temporary_expires_at") or "",
                            "temporary_used_at": prof.get("temporary_used_at") or "",
                            "temporary_created_at": prof.get("temporary_created_at") or "",
                            "remote_enrol_pending": bool(
                                prof.get("remote_enrol_pending")
                            ),
                            "ha_user_id": prof.get("ha_user_id")
                            or prof.get("home_assistant_user_id")
                            or "",
                            "ha_user_name": prof.get("ha_user_name")
                            or prof.get("home_assistant_user_name")
                            or "",
                            "license_plate": _extract_license_plates(prof),
                            "exit_permission": _normalize_exit_permission_http(
                                prof.get("exit_permission")
                            )
                            or EXIT_PERMISSION_MATCH,
                        }
                    )
            await _refresh_face_statuses(hass, us, registry_users, devices, all_users)
            _apply_face_error_sync_overrides(devices, registry_users)
            kpis["pending"] = sum(
                1
                for d in devices
                if d.get("sync_status") != "in_sync" and d.get("online", True)
            )
            kpis["sync_active"] = queue_active or any(
                d.get("online", True) and d.get("sync_status") == "in_progress"
                for d in devices
            )
            last_access_by_user = _merge_last_access(root, all_users)
            event_last_access = _merge_last_access_from_events(aggregated_events, all_users)
            if event_last_access:
                for user_id, timestamp in event_last_access.items():
                    if not timestamp:
                        continue
                    current = last_access_by_user.get(user_id)
                    current_epoch = (
                        AccessHistory._coerce_timestamp(current) if current else 0.0
                    )
                    candidate_epoch = AccessHistory._coerce_timestamp(timestamp)
                    if candidate_epoch >= current_epoch:
                        last_access_by_user[user_id] = timestamp
            if last_access_by_user:
                for entry in registry_users:
                    user_id = entry.get("id")
                    if user_id and user_id in last_access_by_user:
                        entry["last_access"] = last_access_by_user[user_id]
            response["registry_users"] = registry_users

            can_manage_events = _request_is_admin(hass, request)
            impersonated_actor: Optional[Tuple[str, str]] = None
            if impersonation.get("active"):
                impersonated_actor = (
                    str(impersonation.get("user_id") or ""),
                    str(impersonation.get("user_name") or ""),
                )
                can_manage_events = bool(impersonation.get("is_admin"))
            if restricted_view:
                can_manage_events = False
            viewer_user_id = _event_viewer_user_id(
                hass,
                request,
                root,
                self_service,
                actor_identity=impersonated_actor,
            )
            visible_user_ids: Optional[Set[str]] = None
            visible_events = aggregated_events
            if not can_manage_events:
                visible_user_ids = _visible_event_user_ids(
                    settings_store,
                    viewer_user_id,
                    all_users,
                )
                visible_events = _filter_events_for_visible_users(
                    aggregated_events,
                    all_users,
                    visible_user_ids,
                )
                devices = _filter_device_events_for_visible_users(
                    devices,
                    all_users,
                    visible_user_ids,
                )
                response["devices"] = devices
                last_event_epoch = 0.0
                kpis["events_last_sync"] = None
                for item in visible_events:
                    _consider_event_timestamp(item)
                for device in devices:
                    for event in device.get("events", []) or []:
                        _consider_event_timestamp(event)
                if last_event_epoch:
                    try:
                        kpis["events_last_sync"] = dt.datetime.fromtimestamp(
                            last_event_epoch, dt.timezone.utc
                        ).isoformat()
                    except Exception:
                        kpis["events_last_sync"] = last_event_epoch
            response["access_events"] = visible_events
            response["event_access"] = _event_access_payload(
                can_manage=can_manage_events,
                viewer_user_id=viewer_user_id,
                visible_user_ids=visible_user_ids,
                registry_users=registry_users,
            )

            schedules = {}
            ss = root.get("schedules_store")
            if ss:
                try:
                    schedules = ss.all()
                except Exception:
                    schedules = {}
            response["schedules"] = schedules
            try:
                response["schedule_ids"] = await _fetch_device_schedule_ids(root)
            except Exception:
                response["schedule_ids"] = {
                    "24/7 Access": "1001",
                    "No Access": "1002",
                }

            groups: List[str] = []
            gs = root.get("groups_store")
            if gs:
                try:
                    groups = gs.groups()
                except Exception:
                    groups = []
            response["groups"] = groups
            response["all_groups"] = groups

            if restricted_view:
                self_user_id = str((self_service or {}).get("user_id") or viewer_user_id or "").strip()
                restricted_registry_users = [
                    user for user in registry_users if str(user.get("id") or "") == self_user_id
                ]
                response["registry_users"] = restricted_registry_users
                response["devices"] = []
                response["home_assistant_users"] = []
                response["schedules"] = {}
                response["schedule_ids"] = {}
                response["groups"] = []
                response["all_groups"] = []
                response["capabilities"] = {"alarm_relay": False}
                kpis["users"] = len(restricted_registry_users)
                kpis["devices"] = 0
                kpis["pending"] = 0
                kpis["next_sync"] = "—"
                kpis["next_sync_eta"] = None
                kpis["next_health_check_eta"] = None
                kpis["auto_sync_time"] = None
                kpis["events_last_sync"] = None
                response["dashboard_access"] = {
                    "can_manage": False,
                    "self_service": True,
                    "self_user_id": self_user_id,
                    "current_user_id": str(
                        (self_service or {}).get("ha_user_id")
                        or impersonation.get("user_id")
                        or ""
                    ),
                    "current_user_name": str(
                        (self_service or {}).get("ha_user_name")
                        or impersonation.get("user_name")
                        or ""
                    ),
                    "impersonation": impersonation,
                }

        except Exception as err:
            _LOGGER.debug("Failed to build Akuvox state payload: %s", err)
            impersonation = response.get("impersonation") or {}
            restricted_view = restricted_view or (
                has_dashboard_access
                and bool(impersonation.get("active"))
                and not bool(impersonation.get("is_admin"))
            )
            if restricted_view:
                _redact_restricted_dashboard_response(response)

        try:
            response["guest_controls"] = _dashboard_guest_controls(
                hass,
                request,
                root if isinstance(root, dict) else {},
                self_service,
            )
        except Exception:
            response["guest_controls"] = []
        return web.json_response(response)


class AkuvoxUISession(HomeAssistantView):
    url = "/api/akuvox_ac/ui/session"
    name = "api:akuvox_ac:ui_session"
    requires_auth = True

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        user = _request_hass_user(request)
        if not user:
            return _dashboard_access_denied_response()
        session = _create_dashboard_session(hass, user)
        return web.json_response(
            {
                "ok": True,
                "token": session.get("token"),
                "expires_at": session.get("expires_at"),
                "user_id": session.get("user_id"),
                "user_name": session.get("user_name"),
                "is_admin": session.get("is_admin"),
            }
        )


class AkuvoxUIImpersonation(HomeAssistantView):
    url = "/api/akuvox_ac/ui/impersonation"
    name = "api:akuvox_ac:ui_impersonation"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}
        settings = root.get("settings_store") if isinstance(root, dict) else None
        payload = await _dashboard_impersonation_payload(hass, request, settings)
        return web.json_response({"ok": True, "impersonation": payload})

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()

        session = _request_dashboard_session(hass, request)
        if not isinstance(session, dict) or not session.get("is_admin"):
            return web.json_response(
                {"ok": False, "error": "administrator dashboard session required"},
                status=403,
            )

        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}

        root = hass.data.get(DOMAIN, {}) or {}
        settings = root.get("settings_store") if isinstance(root, dict) else None

        stop_requested = bool(payload.get("stop") or payload.get("clear"))
        target_id = str(
            payload.get("user_id")
            or payload.get("target_user_id")
            or payload.get("impersonate_user_id")
            or ""
        ).strip()

        if stop_requested or not target_id:
            _clear_dashboard_impersonation(session)
            current = await _dashboard_impersonation_payload(hass, request, settings)
            return web.json_response({"ok": True, "impersonation": current})

        if target_id == str(session.get("user_id") or "").strip():
            _clear_dashboard_impersonation(session)
            current = await _dashboard_impersonation_payload(hass, request, settings)
            return web.json_response({"ok": True, "impersonation": current})

        user = await _async_get_ha_user(hass, target_id)
        if not _ha_user_id(user) or not _ha_user_is_active(user):
            return web.json_response(
                {
                    "ok": False,
                    "error": "selected user is inactive or unavailable",
                },
                status=400,
            )

        session["impersonate_user_id"] = _ha_user_id(user)
        session["impersonate_user_name"] = _ha_user_name(user)
        session["impersonate_is_admin"] = _ha_user_is_admin(user)
        current = await _dashboard_impersonation_payload(hass, request, settings)
        return web.json_response({"ok": True, "impersonation": current})


# ========================= ACTIONS =========================
class AkuvoxUIAction(AkuvoxUIView):
    url = "/api/akuvox_ac/ui/action"
    name = "api:akuvox_ac:ui_action"

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        has_dashboard_access = _request_can_access_dashboard(hass, request)
        self_service = None if has_dashboard_access else _request_self_service_context(hass, request)
        if not has_dashboard_access and not self_service:
            return _dashboard_access_denied_response()
        raw_root = hass.data.get(DOMAIN, {}) or {}
        root = raw_root if isinstance(raw_root, dict) else {}
        impersonation = await _dashboard_impersonation_payload(
            hass,
            request,
            root.get("settings_store"),
        )
        self_service = _effective_self_service_context(
            hass,
            request,
            root,
            has_dashboard_access=has_dashboard_access,
            impersonation=impersonation,
        )
        restricted_view = bool(self_service) or (
            has_dashboard_access
            and (
                not _request_is_admin(hass, request)
                or (
                    bool(impersonation.get("active"))
                    and not bool(impersonation.get("is_admin"))
                )
            )
        )

        try:
            data = await request.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}

        action = data.get("action")
        payload = data.get("payload") or {}
        if not isinstance(payload, dict):
            payload = {}
        entry_id = data.get("entry_id")
        ctx = request["context"] if "context" in request else None

        def err(msg: Exception | str, code: int = 400):
            text = str(msg) if isinstance(msg, str) else (str(msg) or "unknown error")
            return web.json_response({"ok": False, "error": text}, status=code)

        if restricted_view:
            if not self_service:
                return err("linked Akuvox profile not found", code=403)
            self_user_id = str(self_service.get("user_id") or "").strip()
            if action == "self_edit_profile":
                try:
                    _updates, changes = await async_apply_self_service_profile_change(
                        hass,
                        root,
                        user_id=self_user_id,
                        payload=payload,
                        actor_name=str(self_service.get("ha_user_name") or ""),
                    )
                    return web.json_response(
                        {"ok": True, "user_id": self_user_id, "changes": changes}
                    )
                except Exception as edit_err:
                    return err(edit_err, code=400)
            if action == "remove_face":
                requested_id = normalize_user_id(payload.get("id") or payload.get("user_id"))
                requested_id = requested_id or str(payload.get("id") or payload.get("user_id") or "").strip()
                if requested_id and requested_id != self_user_id:
                    return err("self-service users can only edit their own profile", code=403)
                payload = dict(payload)
                payload["id"] = self_user_id
            elif action == "dashboard_guest_action":
                pass
            else:
                return err("action is unavailable for self-service users", code=403)

        if action == "dashboard_guest_action":
            action_id = str(payload.get("action_id") or "")
            guest_settings = _guest_settings(root)
            config = sanitize_guest_action_config(
                guest_settings.data["guest_actions"].get(action_id)
            ) if guest_settings else None
            if not config or not isinstance(root.get(config["entry_id"]), dict):
                return err("control is not configured", code=404)
            if self_service:
                actor_id = str(self_service.get("user_id") or "")
                guest_user = guest_settings.data["guest_users"].get(actor_id, {})
                profile = root.get("users_store").get(actor_id, {}) if root.get("users_store") else {}
                if (
                    not isinstance(guest_user, dict)
                    or not guest_user.get("enabled")
                    or action_id not in normalize_guest_grants(guest_user.get("actions"))
                    or not _guest_access_window(profile, root)["active"]
                ):
                    return err("control is not permitted for this user", code=403)
                actor_name = str(profile.get("name") or self_service.get("ha_user_name") or actor_id)
            else:
                if not _request_is_admin(hass, request):
                    return err("administrator access required", code=403)
                actor_id, actor_name = _request_actor_identity(hass, request, ctx)
                actor_name = actor_name or actor_id or "HA Administrator"
            try:
                control_grants = set(guest_settings.data["guest_actions"])
                if self_service:
                    control_grants = normalize_guest_grants(guest_user.get("actions"))
                await _execute_configured_guest_action(
                    hass, root, config=config, user_id=actor_id, user_name=actor_name, context=ctx,
                )
                return web.json_response({
                    "ok": True,
                    "custom_toggle_states": _guest_custom_toggle_states(hass, guest_settings, control_grants),
                })
            except Exception as action_err:
                _LOGGER.debug("Dashboard control failed (%s): %s", action_id, action_err)
                return err("control could not be completed", code=502)

        if action == "call_service":
            service = str(payload.get("service") or "").strip()
            if service not in ALLOWED_DASHBOARD_SERVICE_PROXY:
                return err("service is not available from the dashboard", code=403)
            service_data = payload.get("data") or {}
            if not isinstance(service_data, dict):
                service_data = {}
            try:
                await hass.services.async_call(
                    DOMAIN,
                    service,
                    service_data,
                    blocking=True,
                    context=ctx,
                )
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug("Dashboard service proxy failed for %s: %s", service, service_err)
                return err(service_err)

        # Settings
        if action == "set_daily_sync":
            try:
                root["sync_manager"].set_auto_sync_time(payload["time"])
                return web.json_response({"ok": True})
            except Exception as e:
                return err(e)

        if action == "set_auto_reboot":
            try:
                t = payload.get("time")
                days = payload.get("days") or []
                root["sync_manager"].set_auto_reboot(t, days)
                return web.json_response({"ok": True})
            except Exception as e:
                return err(e)

        if action == "extend_user_access":
            raw_user_id = payload.get("id") or payload.get("user_id")
            user_id = normalize_user_id(raw_user_id) or str(raw_user_id or "").strip()
            if not user_id:
                return err("user id is required")
            access_end = _parse_access_date(payload.get("access_end"))
            if not access_end:
                return err("access_end is required")

            users_store = root.get("users_store")
            if not users_store:
                return err("users store unavailable", code=500)
            try:
                profile = users_store.get(user_id) or {}
            except Exception:
                profile = {}
            if not isinstance(profile, dict):
                profile = {}

            schedule_name = None
            schedule_id = None
            status = str(profile.get("status") or "").strip().lower()
            if (
                status == "deleted"
                or str(profile.get("schedule_id") or "").strip() == "1002"
                or str(profile.get("schedule_name") or "").strip().lower() == "no access"
            ):
                schedule_name = "24/7 Access"
                schedule_id = "1001"

            try:
                await users_store.upsert_profile(
                    user_id,
                    access_end=access_end.isoformat(),
                    status="active",
                    schedule_name=schedule_name,
                    schedule_id=schedule_id,
                    temporary_used_at="",
                )
                queue = root.get("sync_queue")
                if queue:
                    queue.mark_change(
                        None,
                        delay_minutes=0,
                        full=True,
                        trigger=f"extend user access: {user_id}",
                    )
                return web.json_response(
                    {"ok": True, "id": user_id, "access_end": access_end.isoformat()}
                )
            except Exception as e:
                return err(e)

        if action == "revoke_user_access":
            raw_user_id = payload.get("id") or payload.get("user_id")
            user_id = normalize_user_id(raw_user_id) or str(raw_user_id or "").strip()
            if not user_id:
                return err("user id is required")
            try:
                await hass.services.async_call(
                    DOMAIN,
                    "delete_user",
                    {"id": user_id},
                    blocking=True,
                    context=ctx,
                )
                return web.json_response({"ok": True, "id": user_id})
            except Exception as e:
                return err(e)

        # Sync / Reboot
        if action == "sync_now":
            queue = root.get("sync_queue")
            try:
                service_data = {"entry_id": entry_id} if entry_id else {}
                await hass.services.async_call(DOMAIN, "sync_now", service_data, blocking=True, context=ctx)
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug("Sync-now service call failed via UI: %s", service_err)
                if not queue:
                    return err(service_err)
                try:
                    await queue.sync_now(entry_id, include_all=not entry_id, full=True)
                    return web.json_response({"ok": True})
                except Exception as queue_err:
                    return err(queue_err)

        if action == "refresh_events":
            try:
                service_data = {"entry_id": entry_id} if entry_id else {}
                await hass.services.async_call(DOMAIN, "refresh_events", service_data, blocking=True, context=ctx)
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug("Refresh-events service call failed via UI: %s", service_err)
                return err(service_err)

        if action == "open_gate":
            try:
                actor_id, actor_name = _request_actor_identity(hass, request, ctx)
                result = await async_open_gate(
                    hass,
                    root,
                    entry_id=entry_id,
                    relay_number=payload.get("relay") or payload.get("relay_number") or payload.get("num"),
                    delay=payload.get("delay"),
                    triggered_by_id=actor_id,
                    triggered_by_name=actor_name,
                )
                return web.json_response(result)
            except Exception as service_err:
                _LOGGER.debug("Open-gate action failed via UI: %s", service_err)
                return err(service_err)

        if action == "hacs_update_check":
            updater = root.get("hacs_auto_updater")
            if not updater or not hasattr(updater, "async_run_check"):
                return err("HACS auto updater is unavailable", code=500)
            try:
                status = await updater.async_run_check(reason="manual", force=True)
                return web.json_response({"ok": True, "hacs_auto_update": status})
            except Exception as service_err:
                _LOGGER.debug("HACS update check failed via UI: %s", service_err)
                return err(service_err)

        if action == "hacs_update_install":
            updater = root.get("hacs_auto_updater")
            if not updater or not hasattr(updater, "async_install_update"):
                return err("HACS auto updater is unavailable", code=500)
            try:
                status = await updater.async_install_update(reason="manual", force=True)
                return web.json_response({"ok": True, "hacs_auto_update": status})
            except Exception as service_err:
                _LOGGER.debug("HACS update install failed via UI: %s", service_err)
                return err(service_err)

        if action == "restart_homeassistant":
            if not _request_can_manage_dashboard_access(request, hass):
                return err("administrator access required", code=403)
            updater = root.get("hacs_auto_updater")
            try:
                if updater and hasattr(updater, "async_restart_now"):
                    status = await updater.async_restart_now(reason="manual")
                else:
                    await hass.services.async_call(
                        "homeassistant",
                        "restart",
                        {},
                        blocking=False,
                        context=ctx,
                    )
                    status = None
                    settings = root.get("settings_store")
                    if settings and hasattr(settings, "update_hacs_auto_update_status"):
                        try:
                            status = await settings.update_hacs_auto_update_status(
                                last_result="restart_requested",
                                last_error=None,
                                restart_scheduled_for=None,
                            )
                        except Exception:
                            status = None
                response = {"ok": True}
                if status is not None:
                    response["hacs_auto_update"] = status
                return web.json_response(response)
            except Exception as service_err:
                _LOGGER.debug("Home Assistant restart failed via UI: %s", service_err)
                return err(service_err)

        if action == "schedule_homeassistant_restart":
            if not _request_can_manage_dashboard_access(request, hass):
                return err("administrator access required", code=403)
            updater = root.get("hacs_auto_updater")
            if not updater or not hasattr(updater, "async_schedule_restart"):
                return err("HACS auto updater is unavailable", code=500)
            try:
                payload_map = payload if isinstance(payload, Mapping) else {}
                restart_at = payload_map.get("restart_at")
                status = await updater.async_schedule_restart(restart_at)
                return web.json_response({"ok": True, "hacs_auto_update": status})
            except Exception as service_err:
                _LOGGER.debug("Home Assistant restart schedule failed via UI: %s", service_err)
                return err(service_err)

        if action == "cancel_homeassistant_restart":
            if not _request_can_manage_dashboard_access(request, hass):
                return err("administrator access required", code=403)
            updater = root.get("hacs_auto_updater")
            if not updater or not hasattr(updater, "async_cancel_restart"):
                return err("HACS auto updater is unavailable", code=500)
            try:
                status = await updater.async_cancel_restart()
                return web.json_response({"ok": True, "hacs_auto_update": status})
            except Exception as service_err:
                _LOGGER.debug("Home Assistant restart schedule cancel failed via UI: %s", service_err)
                return err(service_err)

        if action in ("force_full_sync", "sync_all"):
            queue = root.get("sync_queue")
            manager = root.get("sync_manager")
            try:
                service_data = {"entry_id": entry_id} if entry_id else {}
                await hass.services.async_call(
                    DOMAIN, "force_full_sync", service_data, blocking=True, context=ctx
                )
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug("Force full sync service call failed via UI: %s", service_err)
                if not queue or not manager:
                    return err(service_err)

                triggered_by = _context_user_name(hass, ctx)
                coords: List[Any] = []

                if entry_id:
                    data = root.get(entry_id) or {}
                    coord = data.get("coordinator")
                    if coord:
                        coords.append(coord)
                else:
                    try:
                        for _entry_id, coord, *_ in manager._devices():
                            if coord:
                                coords.append(coord)
                    except Exception:
                        coords = []

                for coord in coords:
                    try:
                        coord._append_event(  # type: ignore[attr-defined]
                            f"Full Sync Triggered by - {triggered_by}"
                        )
                    except Exception:
                        pass

                try:
                    await queue.sync_now(entry_id, include_all=not entry_id)
                    return web.json_response({"ok": True})
                except Exception as queue_err:
                    return err(queue_err)

        if action == "reboot_all":
            try:
                await hass.services.async_call(
                    DOMAIN, "reboot_device", {}, blocking=True, context=ctx
                )
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug("Reboot-all service call failed via UI: %s", service_err)
                triggered_by = _context_user_name(hass, ctx)
                try:
                    await _reboot_devices_direct(root, entry_id=None, triggered_by=triggered_by)
                    return web.json_response({"ok": True})
                except Exception as fallback_err:
                    return err(fallback_err)

        if action == "reboot_device":
            if not entry_id:
                return err("entry_id required")
            try:
                await hass.services.async_call(
                    DOMAIN,
                    "reboot_device",
                    {"entry_id": entry_id},
                    blocking=True,
                    context=ctx,
                )
                return web.json_response({"ok": True})
            except Exception as service_err:
                _LOGGER.debug(
                    "Reboot service call failed via UI for %s: %s", entry_id, service_err
                )
                triggered_by = _context_user_name(hass, ctx)
                try:
                    await _reboot_devices_direct(
                        root, entry_id=entry_id, triggered_by=triggered_by
                    )
                    return web.json_response({"ok": True})
                except Exception as fallback_err:
                    return err(fallback_err)

        if action == "remove_device":
            if not entry_id:
                return err("entry_id required")
            entry = hass.config_entries.async_get_entry(entry_id)
            if not entry:
                return err("device entry not found", code=404)
            try:
                await hass.config_entries.async_remove(entry_id)
                return web.json_response({"ok": True})
            except Exception as remove_err:
                return err(remove_err)

        if action == "remove_face":
            raw_id = payload.get("id") or payload.get("user_id")
            user_id = str(raw_id or "").strip()
            if not user_id:
                return err("id required")
            canonical = normalize_user_id(user_id) or user_id

            users_store = root.get("users_store")
            if users_store:
                try:
                    await users_store.upsert_profile(
                        canonical,
                        face_url="",
                        face_status="",
                        face_synced_at="",
                    )
                except Exception:
                    pass

            manager = root.get("sync_manager")
            if manager:
                try:
                    for _entry_id, coord, api, _ in manager._devices():
                        try:
                            await api.face_delete(canonical)
                        except Exception:
                            continue
                        try:
                            await coord.async_request_refresh()
                        except Exception:
                            pass
                except Exception:
                    pass

            try:
                _remove_face_files(hass, canonical)
            except Exception:
                pass

            queue = root.get("sync_queue")
            if queue:
                try:
                    queue.mark_change(None)
                except Exception:
                    pass

            if restricted_view and self_service:
                await async_send_user_profile_change_notification(
                    hass,
                    root,
                    user_id=canonical,
                    actor_name=str(self_service.get("ha_user_name") or ""),
                    changes=["face photo removed"],
                )

            return web.json_response({"ok": True})

        # Device options
        if action == "set_device_model":
            if not entry_id:
                return err("entry_id required")
            try:
                model = str(payload.get("model") or "").strip()
                if model not in AKUVOX_DEVICE_MODELS:
                    return err("unsupported Akuvox model")
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                entry_obj = hass.config_entries.async_get_entry(entry_id)
                if not entry_obj:
                    return err("device entry not found", code=404)

                new_options = dict(entry_obj.options)
                new_options[CONF_DEVICE_MODEL] = model
                hass.config_entries.async_update_entry(entry_obj, options=new_options)

                opts = bucket.get("options")
                if not isinstance(opts, dict):
                    opts = {}
                    bucket["options"] = opts
                opts[CONF_DEVICE_MODEL] = model
                coord = bucket.get("coordinator")
                health = getattr(coord, "health", None)
                if isinstance(health, dict):
                    health["device_model"] = model

                return web.json_response({"ok": True, "device_model": model})
            except Exception as e:
                return err(e)

        if action == "set_exit_device":
            if not entry_id:
                return err("entry_id required")
            try:
                enabled = bool(payload.get("enabled", True))
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                opts = bucket.get("options")
                if not isinstance(opts, dict):
                    opts = {}
                    bucket["options"] = opts
                opts["exit_device"] = enabled

                entry_obj = hass.config_entries.async_get_entry(entry_id)
                if entry_obj:
                    new_options = dict(entry_obj.options)
                    new_options["exit_device"] = enabled
                    hass.config_entries.async_update_entry(entry_obj, options=new_options)

                queue = root.get("sync_queue")
                if queue:
                    try:
                        queue.mark_change(entry_id)
                    except Exception:
                        pass
                return web.json_response({"ok": True, "exit_device": enabled})
            except Exception as e:
                return err(e)

        if action == "set_device_auto_reboot":
            if not entry_id:
                return err("entry_id required")
            try:
                schedule = normalize_reboot_schedule(payload, strict=True)
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                entry_obj = hass.config_entries.async_get_entry(entry_id)
                if not entry_obj:
                    return err("device entry not found", code=404)
                opts = bucket.get("options")
                if not isinstance(opts, dict):
                    opts = {}
                    bucket["options"] = opts
                opts[CONF_AUTO_REBOOT] = schedule

                new_options = dict(entry_obj.options)
                new_options[CONF_AUTO_REBOOT] = schedule
                hass.config_entries.async_update_entry(entry_obj, options=new_options)

                manager = root.get("sync_manager")
                if manager and hasattr(manager, "_scheduled_reboot_last_run"):
                    manager._scheduled_reboot_last_run.pop(entry_id, None)

                return web.json_response({"ok": True, "auto_reboot": schedule})
            except Exception as e:
                return err(e)

        if action == "set_device_relays":
            if not entry_id:
                return err("entry_id required")
            try:
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                coord = bucket.get("coordinator")
                if not coord:
                    return err("device coordinator not ready", code=409)
                health = getattr(coord, "health", {}) or {}
                device_type = str(health.get("device_type") or "").strip()

                opts = bucket.get("options")
                if not isinstance(opts, dict):
                    opts = {}
                    bucket["options"] = opts

                relays_payload = (
                    payload.get("relays") if isinstance(payload.get("relays"), dict) else payload
                )
                current_roles = _device_relay_roles(opts, device_type)
                if isinstance(relays_payload, dict):
                    for key in ("relay_a", "relay_b"):
                        if key in relays_payload:
                            current_roles[key] = relays_payload[key]
                normalized = normalize_relay_roles(current_roles, device_type)
                opts[CONF_RELAY_ROLES] = normalized

                entry_obj = hass.config_entries.async_get_entry(entry_id)
                if entry_obj:
                    new_options = dict(entry_obj.options)
                    new_options[CONF_RELAY_ROLES] = normalized
                    hass.config_entries.async_update_entry(entry_obj, options=new_options)

                queue = root.get("sync_queue")
                if queue:
                    try:
                        queue.mark_change(entry_id)
                    except Exception:
                        pass

                alarm_any = False
                try:
                    _, alarm_any = _serialize_devices(root)
                except Exception:
                    alarm_any = False

                return web.json_response(
                    {
                        "ok": True,
                        "relay_roles": normalized,
                        "alarm_capable": relay_alarm_capable(normalized),
                        "device_alarm_any": alarm_any,
                    }
                )
            except Exception as e:
                return err(e)

        if action == "get_relay_config":
            if not entry_id:
                return err("entry_id required")
            try:
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                api = bucket.get("api")
                if not api or not hasattr(api, "relay_config"):
                    return err("device api is not ready", code=409)
                config = await api.relay_config()
                return web.json_response({"ok": True, "relay_config": config})
            except Exception as e:
                return err(e)

        if action == "set_relay_delay":
            if not entry_id:
                return err("entry_id required")
            try:
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                api = bucket.get("api")
                if not api or not hasattr(api, "set_relay_delay"):
                    return err("device api is not ready", code=409)
                relay = payload.get("relay") or payload.get("relay_number") or payload.get("num") or 1
                delay = payload.get("delay")
                result = await api.set_relay_delay(relay, delay)
                config = {}
                if hasattr(api, "relay_config"):
                    try:
                        config = await api.relay_config()
                    except Exception:
                        config = {}
                return web.json_response(
                    {
                        "ok": True,
                        "relay": result.get("relay", relay) if isinstance(result, dict) else relay,
                        "delay": result.get("delay", delay) if isinstance(result, dict) else delay,
                        "relay_config": config,
                        "device_response": result,
                    }
                )
            except Exception as e:
                return err(e)

        if action == "wipe_device_records":
            if not entry_id:
                return err("entry_id required")
            try:
                bucket = root.get(entry_id)
                if not isinstance(bucket, dict):
                    return err("device entry not found", code=404)
                api = bucket.get("api")
                coord = bucket.get("coordinator")
                if not api:
                    return err("device api not ready", code=409)
                await api.user_delete_all()
                if coord:
                    try:
                        coord.users = []
                    except Exception:
                        pass
                return web.json_response({"ok": True})
            except Exception as e:
                return err(e)

        # Groups
        if action == "create_group":
            name = str(payload.get("name") or "").strip()
            if not name:
                return err("group name required")
            store = root.get("groups_store")
            if not store:
                return err("groups store not ready", code=500)
            try:
                await store.add_group(name)
                return web.json_response({"ok": True, "groups": store.groups()})
            except Exception as e:
                return err(e)

        if action == "device_set_groups":
            if not entry_id:
                return err("entry_id required")
            raw_groups = payload.get("groups")
            if isinstance(raw_groups, list):
                groups = [str(g).strip() for g in raw_groups if str(g).strip()]
            elif raw_groups:
                groups = [str(raw_groups).strip()]
            else:
                groups = []
            if not groups:
                groups = ["Default"]

            try:
                store = root.get("groups_store")
                if store:
                    valid = set(store.groups())
                    ordered: List[str] = []
                    for g in groups:
                        if g in valid and g not in ordered:
                            ordered.append(g)
                    groups = ordered or ["Default"]

                entry = hass.config_entries.async_get_entry(entry_id)
                if not entry:
                    return err("device entry not found", code=404)

                new_options = dict(entry.options)
                new_options[CONF_DEVICE_GROUPS] = groups
                hass.config_entries.async_update_entry(entry, options=new_options)

                try:
                    bucket = root.get(entry_id)
                    if isinstance(bucket, dict):
                        bucket.setdefault("options", {})["sync_groups"] = groups
                except Exception:
                    pass

                queue = root.get("sync_queue")
                if queue:
                    try:
                        queue.mark_change(entry_id)
                    except Exception:
                        pass

                return web.json_response({"ok": True, "groups": groups})
            except Exception as e:
                return err(e)

        # Schedules
        if action == "upsert_schedule":
            try:
                name = payload["name"]
                spec = payload["spec"]
                await root["schedules_store"].upsert(name, spec)
                root["sync_queue"].mark_change(None, full=True)
                return web.json_response({"ok": True})
            except Exception as e:
                return err(e)

        if action == "delete_schedule":
            try:
                name = payload["name"]
                await root["schedules_store"].delete(name)
                root["sync_queue"].mark_change(None, full=True)
                return web.json_response({"ok": True})
            except Exception as e:
                return err(e)

        if action == "diagnostics_send_request":
            if not entry_id:
                return err("entry_id required")

            manager = root.get("sync_manager")
            if not manager:
                return err("sync manager unavailable", code=500)

            method = str(payload.get("method") or "POST").strip().upper()
            if method not in {"GET", "POST"}:
                return err("method must be GET or POST")

            raw_path = str(payload.get("path") or "").strip()
            if not raw_path:
                return err("path required")

            def _normalize_rel(value: str) -> Optional[str]:
                text = str(value or "").strip()
                if not text:
                    return None
                if not text.startswith("/"):
                    text = "/" + text
                return text

            primary_path = _normalize_rel(raw_path)
            if not primary_path:
                return err("path required")

            rel_paths: List[str] = [primary_path]
            fallbacks = payload.get("fallbacks") or payload.get("rel_paths") or payload.get("alternate_paths")
            if isinstance(fallbacks, (list, tuple)):
                for extra in fallbacks:
                    normalized = _normalize_rel(extra)
                    if normalized and normalized not in rel_paths:
                        rel_paths.append(normalized)

            api = None
            try:
                for dev_entry_id, _coord, dev_api, _opts in manager._devices():  # type: ignore[attr-defined]
                    if dev_entry_id == entry_id:
                        api = dev_api
                        break
            except Exception:
                api = None

            if not api:
                return err("device entry not found", code=404)

            body = None
            if method == "POST":
                body = payload.get("body")
                if body is None:
                    body = {}
                elif not isinstance(body, (dict, list)):
                    return err("payload body must be a JSON object or array")

            try:
                response_payload = await api._request_attempts(  # type: ignore[attr-defined]
                    method, tuple(rel_paths), body if method == "POST" else None
                )
            except Exception as request_err:
                return err(request_err, code=500)

            return web.json_response(
                {
                    "ok": True,
                    "response": response_payload,
                    "request": {
                        "entry_id": entry_id,
                        "method": method,
                        "paths": rel_paths,
                    },
                }
            )

        return err("unknown action")


# ========================= Devices list (still available if needed) =========================
class AkuvoxUIDevices(HomeAssistantView):
    url = "/api/akuvox_ac/ui/devices"
    name = "api:akuvox_ac:ui_devices"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        root = hass.data.get(DOMAIN, {}) or {}

        out: List[Dict[str, str]] = []
        try:
            mgr = root.get("sync_manager")
            if not mgr:
                return web.json_response({"devices": out})

            for entry_id, coord, api, bucket_opts in mgr._devices():
                disp = _best_name(coord, hass.data[DOMAIN].get(entry_id, {}))
                out.append({"id": entry_id, "name": disp})
        except Exception:
            pass

        return web.json_response({"devices": out})


class AkuvoxUISettings(HomeAssistantView):
    url = "/api/akuvox_ac/ui/settings"
    name = "api:akuvox_ac:ui_settings"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}

        settings = root.get("settings_store")
        users_store = root.get("users_store")

        devices, any_alarm = _serialize_devices(root)

        interval = None
        delay = None
        health_interval = None
        health_bounds = (MIN_HEALTH_CHECK_INTERVAL, MAX_HEALTH_CHECK_INTERVAL)
        access_limit = DEFAULT_ACCESS_HISTORY_LIMIT
        access_bounds = (MIN_ACCESS_HISTORY_LIMIT, MAX_ACCESS_HISTORY_LIMIT)
        access_retention_days = DEFAULT_ACCESS_HISTORY_RETENTION_DAYS
        access_retention_bounds = (
            MIN_ACCESS_HISTORY_RETENTION_DAYS,
            MAX_ACCESS_HISTORY_RETENTION_DAYS,
        )
        alerts = {"targets": {}}
        face_integrity_enabled = True
        event_visibility = {"can_manage": False, "rules": {}, "users": []}
        if settings:
            try:
                interval = settings.get_integrity_interval_minutes()
            except Exception:
                interval = None
            try:
                face_integrity_enabled = settings.get_face_integrity_enabled()
            except Exception:
                face_integrity_enabled = True
            try:
                delay = settings.get_auto_sync_delay_minutes()
            except Exception:
                delay = None
            try:
                health_interval = settings.get_health_check_interval_seconds()
            except Exception:
                health_interval = None
            try:
                hb = settings.get_health_check_interval_bounds()
                if isinstance(hb, (tuple, list)) and len(hb) >= 2:
                    health_bounds = (int(hb[0]), int(hb[1]))
            except Exception:
                health_bounds = (MIN_HEALTH_CHECK_INTERVAL, MAX_HEALTH_CHECK_INTERVAL)
            try:
                access_limit = settings.get_access_history_limit()
            except Exception:
                access_limit = DEFAULT_ACCESS_HISTORY_LIMIT
            try:
                ab = settings.get_access_history_bounds()
                if isinstance(ab, (tuple, list)) and len(ab) >= 2:
                    access_bounds = (int(ab[0]), int(ab[1]))
            except Exception:
                access_bounds = (MIN_ACCESS_HISTORY_LIMIT, MAX_ACCESS_HISTORY_LIMIT)
            try:
                access_retention_days = settings.get_access_history_retention_days()
            except Exception:
                access_retention_days = DEFAULT_ACCESS_HISTORY_RETENTION_DAYS
            try:
                rb = settings.get_access_history_retention_bounds()
                if isinstance(rb, (tuple, list)) and len(rb) >= 2:
                    access_retention_bounds = (int(rb[0]), int(rb[1]))
            except Exception:
                access_retention_bounds = (
                    MIN_ACCESS_HISTORY_RETENTION_DAYS,
                    MAX_ACCESS_HISTORY_RETENTION_DAYS,
                )
            try:
                if users_store and hasattr(settings, "prune_stale_alert_users"):
                    await settings.prune_stale_alert_users(users_store)
                if users_store and hasattr(settings, "prune_stale_event_visibility_users"):
                    await settings.prune_stale_event_visibility_users(users_store)
                alerts = {"targets": settings.get_alert_targets()}
            except Exception:
                data = getattr(settings, "data", {})
                if isinstance(data, dict):
                    raw = data.get("alerts") or {}
                    targets = raw.get("targets") if isinstance(raw, dict) else {}
                    alerts = {"targets": targets if isinstance(targets, dict) else {}}

        registry_users: List[Dict[str, str]] = []
        if users_store:
            try:
                for key, prof in (users_store.all() or {}).items():
                    canonical = normalize_user_id(key)
                    if not canonical:
                        continue
                    if _profile_is_empty_reserved(prof):
                        continue
                    status = str((prof or {}).get("status") or "").strip().lower()
                    if status == "deleted":
                        continue
                    name = prof.get("name") or canonical
                    registry_users.append({"id": canonical, "name": name})
            except Exception:
                pass

        registry_users.sort(key=lambda x: x.get("name", "").lower())

        schedules: Dict[str, Any] = {}
        schedules_store = root.get("schedules_store")
        if schedules_store:
            try:
                schedules = schedules_store.all()
            except Exception:
                schedules = {}
        groups: List[str] = []
        groups_store = root.get("groups_store")
        if groups_store:
            try:
                groups = groups_store.groups()
            except Exception:
                groups = []

        credential_prompts = (
            settings.get_credential_prompts()
            if settings and hasattr(settings, "get_credential_prompts")
            else {
                "code": True,
                "token": True,
                "anpr": False,
                "face": True,
            }
        )
        hacs_auto_update = (
            settings.get_hacs_auto_update()
            if settings and hasattr(settings, "get_hacs_auto_update")
            else {
                "enabled": False,
                "interval_hours": 24,
                "check_time": "02:00",
                "auto_install": False,
                "restart_after_install": False,
                "update_entity": "",
                "backup": False,
                "last_result": "disabled",
                "pending_version": None,
                "pending_version_full": None,
                "restart_scheduled_for": None,
            }
        )
        updater = root.get("hacs_auto_updater")
        if updater and hasattr(updater, "status"):
            try:
                hacs_auto_update = updater.status()
            except Exception:
                pass
        dashboard_access = await _dashboard_access_payload(hass, settings, request)
        impersonation = await _dashboard_impersonation_payload(
            hass,
            request,
            settings,
        )
        event_visibility = _settings_event_visibility_payload(
            settings,
            registry_users,
            can_manage=_request_is_admin(hass, request),
        )
        guest_settings = _guest_settings(root)
        guest_configuration = {
            "users": {}, "actions": {}, "custom_toggles": [], "cameras": [], "gate_state_entity": "",
            "page_title": "Guest access", "active_ip_lockouts": 0,
            "property_latitude": "", "property_longitude": "", "geofence_radius_m": 100,
        }
        if guest_settings:
            guest_configuration["gate_state_entity"] = str(
                guest_settings.data.get("guest_gate_state_entity") or ""
            )
            guest_configuration["page_title"] = str(
                guest_settings.data.get("guest_page_title") or "Guest access"
            )
            guest_configuration["property_latitude"] = str(
                guest_settings.data.get("guest_property_latitude") or ""
            )
            guest_configuration["property_longitude"] = str(
                guest_settings.data.get("guest_property_longitude") or ""
            )
            try:
                radius = int(guest_settings.data.get("guest_geofence_radius_m") or 100)
                guest_configuration["geofence_radius_m"] = radius if 25 <= radius <= 5000 else 100
            except (TypeError, ValueError, OverflowError):
                guest_configuration["geofence_radius_m"] = 100
            lockouts = guest_settings.data.get("guest_ip_lockouts")
            now = time.time()
            if isinstance(lockouts, dict):
                guest_configuration["active_ip_lockouts"] = sum(
                    1 for record in lockouts.values()
                    if isinstance(record, dict) and _guest_lockout_timestamp(record, "locked_until") > now
                )
            guest_configuration["users"] = {
                str(user_id): {
                    "enabled": bool(value.get("enabled")),
                    "has_link": bool(value.get("secret_hash")),
                    "actions": sorted(normalize_guest_grants(value.get("actions"))),
                    "devices": [
                        {
                            "id": str(device_id),
                            "approved": bool(device.get("approved")),
                            "label": str(device.get("label") or "Browser")[:80],
                            "user_agent": str(device.get("user_agent") or "")[:512],
                            "platform": str(device.get("platform") or "")[:80],
                            "language": str(device.get("language") or "")[:35],
                            "first_seen": str(device.get("first_seen") or ""),
                            "last_seen": str(device.get("last_seen") or ""),
                        }
                        for device_id, device in (value.get("devices") or {}).items()
                        if isinstance(device, dict)
                    ] if isinstance(value.get("devices", {}), dict) else [],
                }
                for user_id, value in guest_settings.data["guest_users"].items()
                if isinstance(value, dict)
            }
            guest_configuration["actions"] = {
                action: sanitize_guest_action_config(value)
                for action, value in guest_settings.data["guest_actions"].items()
                if (action in ALLOWED_GUEST_ACTIONS or custom_toggle_action_parts(action))
                and sanitize_guest_action_config(value)
            }
            custom_toggles = guest_settings.data.get("guest_custom_toggles")
            if isinstance(custom_toggles, dict):
                guest_configuration["custom_toggles"] = [
                    {"id": toggle_id, "label": str(value.get("label") or toggle_id), "entity_id": str(value.get("entity_id") or "")}
                    for toggle_id, value in sorted(custom_toggles.items())
                    if isinstance(value, dict)
                    and sanitize_guest_action_config(guest_settings.data["guest_actions"].get(f"custom_{toggle_id}_on"))
                    and sanitize_guest_action_config(guest_settings.data["guest_actions"].get(f"custom_{toggle_id}_off"))
                ]
            guest_configuration["cameras"] = [
                {
                    "camera_id": camera_id,
                    "display_name": value.get("display_name") or camera_id,
                    "entry_id": value.get("entry_id"),
                    "remote_ip": value.get("remote_ip", ""),
                    "manufacturer": "hikvision",
                    "front_is_arrival": value.get("front_is_arrival", True) is not False,
                    "last_seen": value.get("last_seen") or "",
                }
                for camera_id, value in guest_settings.data["anpr_cameras"].items()
                if isinstance(value, dict) and value.get("enabled")
            ]

        return web.json_response(
            {
                "ok": True,
                "integrity_interval_minutes": interval,
                "face_integrity_enabled": face_integrity_enabled,
                "auto_sync_delay_minutes": delay,
                "health_check_interval_seconds": health_interval,
                "alerts": alerts,
                "registry_users": registry_users,
                "schedules": schedules,
                "devices": devices,
                "capabilities": {"alarm_relay": any_alarm},
                "min_minutes": 5,
                "max_minutes": 24 * 60,
                "min_auto_sync_delay_minutes": 5,
                "max_auto_sync_delay_minutes": 60,
                "min_health_check_interval_seconds": health_bounds[0],
                "max_health_check_interval_seconds": health_bounds[1],
                "access_event_limit": access_limit,
                "min_access_event_limit": access_bounds[0],
                "max_access_event_limit": access_bounds[1],
                "access_event_retention_days": access_retention_days,
                "min_access_event_retention_days": access_retention_bounds[0],
                "max_access_event_retention_days": access_retention_bounds[1],
                "credential_prompts": credential_prompts,
                "hacs_auto_update": hacs_auto_update,
                "min_hacs_auto_update_interval_hours": 1,
                "max_hacs_auto_update_interval_hours": 168,
                "default_hacs_auto_update_check_time": "02:00",
                "groups": groups,
                "dashboard_access": dashboard_access,
                "event_visibility": event_visibility,
                "impersonation": impersonation,
                "guest_configuration": guest_configuration,
            }
        )

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}

        try:
            payload = await request.json()
        except Exception:
            payload = {}

        settings = root.get("settings_store")
        users_store = root.get("users_store")
        manager = root.get("sync_manager")
        queue = root.get("sync_queue")

        response: Dict[str, Any] = {"ok": True}

        if "dashboard_access" in payload:
            if not _request_can_manage_dashboard_access(request, hass):
                return web.json_response(
                    {"ok": False, "error": "administrator access required"},
                    status=403,
                )
            if not settings or not hasattr(settings, "set_dashboard_access"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)
            try:
                await settings.set_dashboard_access(payload.get("dashboard_access"))
                response["dashboard_access"] = await _dashboard_access_payload(
                    hass, settings, request
                )
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "event_visibility" in payload:
            if not _request_can_manage_dashboard_access(request, hass):
                return web.json_response(
                    {"ok": False, "error": "administrator access required"},
                    status=403,
                )
            if not settings or not hasattr(settings, "set_event_visibility"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)
            try:
                await settings.set_event_visibility(payload.get("event_visibility"))
                if users_store and hasattr(settings, "prune_stale_event_visibility_users"):
                    await settings.prune_stale_event_visibility_users(users_store)
                response["event_visibility"] = _settings_event_visibility_payload(
                    settings,
                    _registry_users_payload(users_store),
                    can_manage=_request_is_admin(hass, request),
                )
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "integrity_interval_minutes" in payload:
            minutes = payload.get("integrity_interval_minutes")
            if manager and hasattr(manager, "set_integrity_interval"):
                try:
                    manager.set_integrity_interval(minutes)
                    if hasattr(manager, "get_integrity_interval_minutes"):
                        response["integrity_interval_minutes"] = manager.get_integrity_interval_minutes()
                except Exception as err:
                    return web.json_response({"ok": False, "error": str(err)}, status=400)
            elif settings:
                try:
                    value = int(minutes)
                except Exception:
                    return web.json_response({"ok": False, "error": "invalid interval"}, status=400)
                value = max(5, min(24 * 60, value))
                try:
                    await settings.set_integrity_interval_minutes(value)
                    response["integrity_interval_minutes"] = value
                except Exception as err:
                    return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "face_integrity_enabled" in payload:
            if not settings or not hasattr(settings, "set_face_integrity_enabled"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)
            enabled = payload.get("face_integrity_enabled")
            try:
                await settings.set_face_integrity_enabled(bool(enabled))
                response["face_integrity_enabled"] = settings.get_face_integrity_enabled()
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "auto_sync_delay_minutes" in payload:
            if not settings or not hasattr(settings, "set_auto_sync_delay_minutes"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)

            minutes = payload.get("auto_sync_delay_minutes")
            try:
                value = int(minutes)
            except Exception:
                return web.json_response({"ok": False, "error": "invalid delay"}, status=400)
            value = max(5, min(60, value))
            try:
                await settings.set_auto_sync_delay_minutes(value)
                response["auto_sync_delay_minutes"] = settings.get_auto_sync_delay_minutes()
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

            if queue and hasattr(queue, "refresh_default_delay"):
                try:
                    queue.refresh_default_delay()
                except Exception:
                    pass

        if "health_check_interval_seconds" in payload:
            if not settings or not hasattr(settings, "set_health_check_interval_seconds"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)

            seconds_raw = payload.get("health_check_interval_seconds")
            try:
                seconds = await settings.set_health_check_interval_seconds(seconds_raw)
            except ValueError as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

            response["health_check_interval_seconds"] = seconds

            interval_td = timedelta(seconds=max(MIN_HEALTH_CHECK_INTERVAL, min(MAX_HEALTH_CHECK_INTERVAL, seconds)))
            for key, data in list(root.items()):
                if not isinstance(data, dict):
                    continue
                coord = data.get("coordinator")
                if coord and hasattr(coord, "update_interval"):
                    coord.update_interval = interval_td

        if "access_event_limit" in payload:
            if not settings or not hasattr(settings, "set_access_history_limit"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)

            try:
                limit_value = await settings.set_access_history_limit(payload.get("access_event_limit"))
            except ValueError as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

            response["access_event_limit"] = limit_value

            history = root.get("access_history")
            if history and hasattr(history, "prune"):
                try:
                    persist_limit = access_history_storage_limit(root)
                    cutoff = access_history_retention_cutoff(root)
                    changed = history.prune(persist_limit, min_timestamp=cutoff)
                    if changed:
                        schedule_access_history_persist(hass, root, persist_limit)
                except Exception:
                    pass

        if "access_event_retention_days" in payload:
            if not settings or not hasattr(settings, "set_access_history_retention_days"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)

            try:
                retention_days = await settings.set_access_history_retention_days(
                    payload.get("access_event_retention_days")
                )
            except ValueError as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

            response["access_event_retention_days"] = retention_days

            history = root.get("access_history")
            if history and hasattr(history, "prune"):
                try:
                    persist_limit = access_history_storage_limit(root)
                    cutoff = access_history_retention_cutoff(root)
                    changed = history.prune(persist_limit, min_timestamp=cutoff)
                    schedule_access_history_persist(hass, root, persist_limit)
                    if not changed:
                        pass
                except Exception:
                    pass

        if "alerts" in payload and settings and hasattr(settings, "set_alert_targets"):
            alerts_payload = payload.get("alerts") or {}
            targets = alerts_payload.get("targets") if isinstance(alerts_payload, dict) else {}
            try:
                await settings.set_alert_targets(targets)
                if users_store and hasattr(settings, "prune_stale_alert_users"):
                    await settings.prune_stale_alert_users(users_store)
                response["alerts"] = {"targets": settings.get_alert_targets()}
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "credential_prompts" in payload:
            if not settings or not hasattr(settings, "set_credential_prompts"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)
            try:
                updated = await settings.set_credential_prompts(payload.get("credential_prompts"))
                response["credential_prompts"] = updated
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        if "hacs_auto_update" in payload:
            if not settings or not hasattr(settings, "set_hacs_auto_update"):
                return web.json_response({"ok": False, "error": "settings unavailable"}, status=500)
            try:
                updated = await settings.set_hacs_auto_update(payload.get("hacs_auto_update"))
                updater = root.get("hacs_auto_updater")
                if updater and hasattr(updater, "apply_settings"):
                    updater.apply_settings()
                if updater and hasattr(updater, "status"):
                    try:
                        updated = updater.status()
                    except Exception:
                        pass
                response["hacs_auto_update"] = updated
            except Exception as err:
                return web.json_response({"ok": False, "error": str(err)}, status=400)

        return web.json_response(response)


# ========================= NEW: list HA mobile app targets =========================
class AkuvoxUIPhones(HomeAssistantView):
    """
    GET -> { phones: [ { service: "mobile_app_johns_iphone", name: "Johns Iphone" }, ... ] }
    """
    url = "/api/akuvox_ac/ui/phones"
    name = "api:akuvox_ac:ui_phones"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        phones: List[Dict[str, str]] = []

        try:
            svc = hass.services.async_services()  # { domain: { service: Service } }
            notify_services = svc.get("notify", {}) or {}
            for service_name in notify_services.keys():
                if not isinstance(service_name, str):
                    continue
                if not service_name.startswith("mobile_app_"):
                    continue
                # derive a friendlier label
                pretty = service_name.replace("mobile_app_", "").replace("_", " ").strip()
                if not pretty:
                    pretty = service_name
                phones.append({"service": service_name, "name": pretty.title()})
        except Exception:
            pass

        # stable ordering
        phones.sort(key=lambda x: x["name"].lower())
        return web.json_response({"phones": phones})


# ========================= Device diagnostics =========================
class AkuvoxUIDiagnostics(HomeAssistantView):
    url = "/api/akuvox_ac/ui/diagnostics"
    name = "api:akuvox_ac:ui_diagnostics"
    requires_auth = False

    def _resolve_history_limits(self, root: Dict[str, Any]) -> Tuple[int, int, int]:
        settings = root.get("settings_store")
        current = DEFAULT_DIAGNOSTICS_HISTORY_LIMIT
        min_limit = MIN_DIAGNOSTICS_HISTORY_LIMIT
        max_limit = MAX_DIAGNOSTICS_HISTORY_LIMIT

        if settings and hasattr(settings, "get_diagnostics_history_limit"):
            try:
                current = settings.get_diagnostics_history_limit()
            except Exception:
                current = DEFAULT_DIAGNOSTICS_HISTORY_LIMIT
            try:
                bounds = settings.get_diagnostics_history_bounds()
                if isinstance(bounds, (tuple, list)) and len(bounds) >= 2:
                    min_limit = int(bounds[0])
                    max_limit = int(bounds[1])
            except Exception:
                min_limit = MIN_DIAGNOSTICS_HISTORY_LIMIT
                max_limit = MAX_DIAGNOSTICS_HISTORY_LIMIT

        if min_limit > max_limit:
            min_limit, max_limit = max_limit, min_limit

        if current < min_limit:
            current = min_limit
        if current > max_limit:
            current = max_limit

        return current, min_limit, max_limit

    @staticmethod
    def _copy_json(value: Any) -> Any:
        try:
            return json.loads(json.dumps(value))
        except Exception:
            if isinstance(value, dict):
                out: Dict[str, Any] = {}
                for key, item in value.items():
                    try:
                        out[key] = AkuvoxUIDiagnostics._copy_json(item)
                    except Exception:
                        pass
                return out
            if isinstance(value, list):
                out_list: List[Any] = []
                for item in value:
                    try:
                        out_list.append(AkuvoxUIDiagnostics._copy_json(item))
                    except Exception:
                        pass
                return out_list
            return value

    @staticmethod
    def _normalize_path_from_request(req: Dict[str, Any]) -> str:
        path_candidate = req.get("path")
        if isinstance(path_candidate, str) and path_candidate.strip():
            candidate = path_candidate.strip()
        else:
            url_candidate = req.get("url")
            candidate = ""
            if isinstance(url_candidate, str) and url_candidate.strip():
                try:
                    parsed = urlsplit(url_candidate)
                    candidate = parsed.path or ""
                except Exception:
                    candidate = url_candidate
        candidate = (candidate or "").strip()
        if candidate and not candidate.startswith("/"):
            candidate = "/" + candidate
        return candidate

    @staticmethod
    def _payload_has_face(value: Any) -> bool:
        if isinstance(value, dict):
            for key, item in value.items():
                if isinstance(key, str) and "face" in key.lower():
                    return True
                if AkuvoxUIDiagnostics._payload_has_face(item):
                    return True
            return False
        if isinstance(value, (list, tuple, set)):
            for item in value:
                if AkuvoxUIDiagnostics._payload_has_face(item):
                    return True
            return False
        if isinstance(value, str):
            return "face" in value.lower()
        return False

    @staticmethod
    def _request_is_face_related(req: Dict[str, Any]) -> bool:
        if not isinstance(req, dict):
            return False
        for key in ("diag_type", "diagType", "type"):
            value = req.get(key)
            if isinstance(value, str) and "face" in value.lower():
                return True
        for key in ("path", "url"):
            value = req.get(key)
            if isinstance(value, str) and "face" in value.lower():
                return True
        payload = req.get("payload")
        if isinstance(payload, dict):
            if AkuvoxUIDiagnostics._payload_has_face(payload):
                return True
            action = payload.get("action") or payload.get("Action")
            target = payload.get("target") or payload.get("Target")
            if isinstance(action, str) and "face" in action.lower():
                return True
            if isinstance(target, str) and "face" in target.lower():
                return True
        return False

    def _summarize_face_attempts(
        self, devices: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        summary: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()

        for device in devices:
            if not isinstance(device, dict):
                continue
            entry_id = str(device.get("entry_id") or "").strip()
            device_name = str(device.get("name") or "").strip() or entry_id or "Akuvox Device"
            requests = device.get("requests") if isinstance(device.get("requests"), list) else []
            for req in requests:
                if not isinstance(req, dict):
                    continue
                if not self._request_is_face_related(req):
                    continue

                method = str(req.get("method") or "GET").upper()
                path = self._normalize_path_from_request(req)

                diag_type = ""
                for key in ("diag_type", "diagType", "type"):
                    candidate = req.get(key)
                    if isinstance(candidate, str) and candidate.strip():
                        diag_type = candidate.strip()
                        break

                payload_raw = req.get("payload")
                payload_dict = payload_raw if isinstance(payload_raw, dict) else None

                target = ""
                action = ""
                if payload_dict:
                    for key in ("target", "Target"):
                        candidate = payload_dict.get(key)
                        if isinstance(candidate, str) and candidate.strip():
                            target = candidate.strip()
                            break
                    for key in ("action", "Action"):
                        candidate = payload_dict.get(key)
                        if isinstance(candidate, str) and candidate.strip():
                            action = candidate.strip()
                            break

                payload_keys: List[str] = []
                data_keys: List[str] = []
                if payload_dict:
                    payload_keys = sorted({str(k).lower() for k in payload_dict.keys() if str(k).strip()})
                    data_section = payload_dict.get("data")
                    if isinstance(data_section, dict):
                        data_keys = sorted({str(k).lower() for k in data_section.keys() if str(k).strip()})

                signature_data = {
                    "method": method,
                    "path": path,
                    "diag": diag_type.lower(),
                    "target": target.lower(),
                    "action": action.lower(),
                    "payload_keys": tuple(payload_keys),
                    "data_keys": tuple(data_keys),
                }
                signature = json.dumps(signature_data, sort_keys=True)

                entry = summary.get(signature)
                if not entry:
                    entry = {
                        "method": method,
                        "path": path,
                        "diag_type": diag_type,
                        "target": target,
                        "action": action,
                        "payload_keys": payload_keys,
                        "data_keys": data_keys,
                        "count": 0,
                        "devices": {},
                        "first_seen": None,
                        "last_seen": None,
                        "last_status": None,
                        "last_error": None,
                        "status_codes": [],
                        "ok_count": 0,
                        "error_count": 0,
                        "payload": None,
                        "last_entry_id": "",
                        "last_device_name": "",
                    }
                    summary[signature] = entry

                entry["count"] += 1
                timestamp = req.get("timestamp")
                if isinstance(timestamp, str) and timestamp:
                    if not entry["first_seen"] or timestamp < entry["first_seen"]:
                        entry["first_seen"] = timestamp
                    if not entry["last_seen"] or timestamp > entry["last_seen"]:
                        entry["last_seen"] = timestamp

                status = req.get("status")
                if status is not None:
                    entry["last_status"] = status
                    entry["status_codes"].append(status)

                if req.get("ok") is True:
                    entry["ok_count"] += 1
                elif req.get("ok") is False:
                    entry["error_count"] += 1

                if req.get("error") and isinstance(req.get("error"), str):
                    entry["last_error"] = req.get("error")

                if payload_dict is not None:
                    entry["payload"] = self._copy_json(payload_dict)

                if entry_id:
                    entry.setdefault("devices", {})[entry_id] = device_name
                    entry["last_entry_id"] = entry_id
                if device_name:
                    entry["last_device_name"] = device_name

        results: List[Dict[str, Any]] = []
        sorted_entries = sorted(
            summary.values(), key=lambda item: item.get("last_seen") or "", reverse=True
        )
        for idx, entry in enumerate(sorted_entries, start=1):
            devices_list = []
            for dev_id, name in sorted(entry.get("devices", {}).items(), key=lambda pair: (pair[1] or pair[0])):
                devices_list.append({"entry_id": dev_id, "name": name})

            result: Dict[str, Any] = {
                "key": f"face_attempt_{idx}",
                "method": entry.get("method"),
                "path": entry.get("path"),
                "diag_type": entry.get("diag_type"),
                "target": entry.get("target"),
                "action": entry.get("action"),
                "payload_keys": entry.get("payload_keys", []),
                "data_keys": entry.get("data_keys", []),
                "count": entry.get("count", 0),
                "first_seen": entry.get("first_seen"),
                "last_seen": entry.get("last_seen"),
                "last_status": entry.get("last_status"),
                "last_error": entry.get("last_error"),
                "ok_count": entry.get("ok_count", 0),
                "error_count": entry.get("error_count", 0),
                "devices": devices_list,
                "payload": entry.get("payload"),
                "last_entry_id": entry.get("last_entry_id"),
                "last_device_name": entry.get("last_device_name"),
            }

            status_codes = entry.get("status_codes")
            if status_codes:
                result["status_codes"] = status_codes[-5:]

            results.append(result)

        return results

    @staticmethod
    def _format_notification_target(target: Any) -> str:
        raw = str(target or "").strip()
        if not raw:
            return "unknown target"
        normalized = raw
        if normalized.lower().startswith("mobile_app_"):
            normalized = normalized[len("mobile_app_") :]
        normalized = normalized.replace("_", " ").replace(".", " ")
        normalized = " ".join(part for part in normalized.split() if part)
        return normalized or raw

    @classmethod
    def _notification_target_item(
        cls,
        target: Any,
        *,
        channel: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        text = str(target or "").strip()
        if not text:
            return None
        item: Dict[str, Any] = {
            "target": text,
            "target_label": cls._format_notification_target(text),
        }
        if channel:
            item["channel"] = channel
        return item

    def _notification_rules_snapshot(
        self,
        root: Dict[str, Any],
    ) -> Dict[str, Any]:
        alert_targets: List[Dict[str, Any]] = []
        settings = root.get("settings_store")
        targets: Dict[str, Any] = {}
        if settings and hasattr(settings, "get_alert_targets"):
            try:
                targets = settings.get_alert_targets()
            except Exception:
                targets = {}
        elif settings:
            data = getattr(settings, "data", {})
            alerts = data.get("alerts") if isinstance(data, dict) else {}
            raw_targets = alerts.get("targets") if isinstance(alerts, dict) else {}
            if isinstance(raw_targets, dict):
                targets = raw_targets

        if isinstance(targets, dict):
            for target, cfg in sorted(targets.items(), key=lambda pair: str(pair[0])):
                item = self._notification_target_item(
                    target,
                    channel="alert_notification",
                )
                if not item:
                    continue
                config = cfg if isinstance(cfg, dict) else {}
                granted = config.get("granted") if isinstance(config.get("granted"), dict) else {}
                users_raw = granted.get("users") if isinstance(granted, dict) else []
                if isinstance(users_raw, (list, tuple, set)):
                    granted_users = [
                        str(user).strip()
                        for user in users_raw
                        if user not in (None, "") and str(user).strip()
                    ]
                elif isinstance(users_raw, str) and users_raw.strip():
                    granted_users = [users_raw.strip()]
                else:
                    granted_users = []
                item.update(
                    {
                        "device_offline": bool(config.get("device_offline")),
                        "integrity_failed": bool(config.get("integrity_failed")),
                        "access_expiring": bool(config.get("access_expiring")),
                        "any_denied": bool(config.get("any_denied")),
                        "granted_any": bool(granted.get("any")),
                        "granted_users": granted_users,
                    }
                )
                alert_targets.append(item)

        access_targets_by_device: List[Dict[str, Any]] = []
        manager = root.get("sync_manager")
        if manager:
            try:
                for entry_id, coord, _api, _opts in manager._devices():  # type: ignore[attr-defined]
                    storage = getattr(coord, "storage", None)
                    data = getattr(storage, "data", {}) if storage else {}
                    notifications = data.get("notifications") if isinstance(data, dict) else {}
                    raw_targets = (
                        notifications.get("targets")
                        if isinstance(notifications, dict)
                        else []
                    )
                    target_items: List[Dict[str, Any]] = []
                    if isinstance(raw_targets, (list, tuple, set)):
                        for target in raw_targets:
                            item = self._notification_target_item(
                                target,
                                channel="access_notification",
                            )
                            if item:
                                target_items.append(item)
                    elif isinstance(raw_targets, str) and raw_targets.strip():
                        item = self._notification_target_item(
                            raw_targets,
                            channel="access_notification",
                        )
                        if item:
                            target_items.append(item)

                    name = (
                        getattr(coord, "display_name", None)
                        or getattr(coord, "device_name", None)
                        or entry_id
                    )
                    access_targets_by_device.append(
                        {
                            "entry_id": entry_id,
                            "device_name": name,
                            "targets": target_items,
                        }
                    )
            except Exception as err:  # pragma: no cover - best effort
                _LOGGER.debug("Failed to assemble notification rules: %s", err)

        return {
            "alert_targets": alert_targets,
            "access_targets_by_device": access_targets_by_device,
        }

    def _notification_diagnostics_snapshot(
        self,
        root: Dict[str, Any],
        limit: int = 200,
    ) -> List[Dict[str, Any]]:
        records: List[Dict[str, Any]] = []
        manager = root.get("sync_manager")
        if manager:
            try:
                for entry_id, coord, _api, _opts in manager._devices():  # type: ignore[attr-defined]
                    device_name = (
                        getattr(coord, "display_name", None)
                        or getattr(coord, "device_name", None)
                        or entry_id
                    )
                    storage = getattr(coord, "storage", None)
                    data = getattr(storage, "data", {}) if storage else {}
                    raw_records = (
                        data.get("notification_diagnostics")
                        if isinstance(data, dict)
                        else []
                    )
                    if not isinstance(raw_records, list):
                        continue
                    for raw in raw_records:
                        if not isinstance(raw, dict):
                            continue
                        record = self._copy_json(raw)
                        if not isinstance(record, dict):
                            continue
                        record.setdefault("entry_id", entry_id)
                        record.setdefault("device_name", device_name)
                        records.append(record)
            except Exception as err:  # pragma: no cover - best effort
                _LOGGER.debug("Failed to assemble notification diagnostics: %s", err)

        records.sort(key=lambda item: str(item.get("timestamp") or ""), reverse=True)
        return records[: max(1, int(limit or 1))]

    async def _build_payload(
        self, root: Dict[str, Any], limit_override: Optional[int] = None
    ) -> Dict[str, Any]:
        current_limit, min_limit, max_limit = self._resolve_history_limits(root)
        limit = current_limit if limit_override is None else limit_override
        try:
            limit = int(limit)
        except Exception:
            limit = current_limit
        if limit < min_limit:
            limit = min_limit
        if limit > max_limit:
            limit = max_limit

        devices: List[Dict[str, Any]] = []
        manager = root.get("sync_manager")
        if manager:
            try:
                for entry_id, coord, api, _opts in manager._devices():  # type: ignore[attr-defined]
                    try:
                        recent = api.recent_requests(limit)
                    except Exception:
                        recent = []

                    name = (
                        getattr(coord, "display_name", None)
                        or coord.health.get("name")
                        or entry_id
                    )
                    info: Dict[str, Any] = {
                        "entry_id": entry_id,
                        "name": name,
                        "device_type": coord.health.get("device_type"),
                        "ip": coord.health.get("ip"),
                        "host": getattr(api, "host", None),
                        "port": getattr(api, "port", None),
                        "requests": recent,
                    }
                    if recent:
                        info["last_request_at"] = recent[0].get("timestamp")
                    devices.append(info)
            except Exception as err:  # pragma: no cover - best effort
                _LOGGER.debug("Failed to assemble diagnostics payload: %s", err)

        settings_store = root.get("settings_store")
        users_store = root.get("users_store")
        if settings_store and users_store and hasattr(settings_store, "prune_stale_alert_users"):
            try:
                await settings_store.prune_stale_alert_users(users_store)
            except Exception:
                pass

        access_limit = DEFAULT_ACCESS_HISTORY_LIMIT
        access_bounds = (MIN_ACCESS_HISTORY_LIMIT, MAX_ACCESS_HISTORY_LIMIT)
        if settings_store and hasattr(settings_store, "get_access_history_limit"):
            try:
                access_limit = settings_store.get_access_history_limit()
            except Exception:
                access_limit = DEFAULT_ACCESS_HISTORY_LIMIT
            try:
                bounds = settings_store.get_access_history_bounds()
                if isinstance(bounds, (tuple, list)) and len(bounds) >= 2:
                    access_bounds = (int(bounds[0]), int(bounds[1]))
            except Exception:
                access_bounds = (MIN_ACCESS_HISTORY_LIMIT, MAX_ACCESS_HISTORY_LIMIT)

        min_access, max_access = access_bounds
        if min_access > max_access:
            min_access, max_access = max_access, min_access
        access_bounds = (min_access, max_access)

        if access_limit < min_access:
            access_limit = min_access
        if access_limit > max_access:
            access_limit = max_access

        history = root.get("access_history")
        aggregated_events: List[Dict[str, Any]] = []
        if history and hasattr(history, "snapshot"):
            try:
                cutoff = access_history_retention_cutoff(root)
                aggregated_events = history.snapshot(access_limit, min_timestamp=cutoff)
            except Exception:
                aggregated_events = []

        events_last_sync: Optional[str] = None
        last_event_epoch = 0.0
        for event in aggregated_events:
            if not isinstance(event, dict):
                continue
            ts_value = AccessHistory._coerce_timestamp(event.get("_t"))
            if not ts_value:
                ts_value = AccessHistory._coerce_timestamp(_event_timestamp_value(event))
            if ts_value and ts_value > last_event_epoch:
                last_event_epoch = ts_value

        if last_event_epoch:
            try:
                events_last_sync = dt.datetime.fromtimestamp(
                    last_event_epoch, dt.timezone.utc
                ).isoformat()
            except Exception:
                events_last_sync = str(last_event_epoch)

        return {
            "ok": True,
            "devices": devices,
            "history_limit": limit,
            "min_history_limit": min_limit,
            "max_history_limit": max_limit,
            "face_attempts": self._summarize_face_attempts(devices),
            "access_events": aggregated_events,
            "notification_events": self._notification_diagnostics_snapshot(root),
            "notification_rules": self._notification_rules_snapshot(root),
            "access_event_limit": access_limit,
            "min_access_event_limit": min_access,
            "max_access_event_limit": max_access,
            "events_last_sync": events_last_sync,
        }

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}
        payload = await self._build_payload(root)
        return web.json_response(payload)

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}

        settings = root.get("settings_store")
        if not settings or not hasattr(settings, "set_diagnostics_history_limit"):
            return web.json_response(
                {"ok": False, "error": "settings unavailable"}, status=500
            )

        try:
            data = await request.json()
        except Exception:
            data = {}

        if "history_limit" not in data:
            return web.json_response(
                {"ok": False, "error": "history_limit required"}, status=400
            )

        try:
            new_limit = await settings.set_diagnostics_history_limit(
                data.get("history_limit")
            )
        except ValueError as err:
            return web.json_response({"ok": False, "error": str(err)}, status=400)
        except Exception as err:
            return web.json_response({"ok": False, "error": str(err)}, status=500)

        manager = root.get("sync_manager")
        if manager:
            try:
                for _entry_id, _coord, api, _opts in manager._devices():  # type: ignore[attr-defined]
                    try:
                        api.set_diagnostics_history_limit(new_limit)
                    except Exception:
                        pass
            except Exception:  # pragma: no cover - best effort
                pass

        payload = await self._build_payload(root, limit_override=new_limit)
        return web.json_response(payload)


class AkuvoxUISupportBundle(AkuvoxUIDiagnostics):
    url = "/api/akuvox_ac/ui/support_bundle"
    name = "api:akuvox_ac:ui_support_bundle"
    requires_auth = False

    _SENSITIVE_KEY_FRAGMENTS = (
        "password",
        "passwd",
        "secret",
        "token",
        "authsig",
        "authorization",
        "cookie",
        "session",
        "api_key",
        "apikey",
        "bearer",
        "pin",
        "phone",
        "phonenumber",
        "mobile",
        "license_plate",
        "plate",
    )
    _LOG_NEEDLES = (
        "akuvox",
        "ak_access",
        "ak_ac",
        "facedata",
        "faceregister",
        "face upload",
        "face sync",
        "face profile",
        "filetool",
        "user.add",
        "user.set",
        "retcode",
    )
    _LOG_EXCLUDE_NEEDLES = (
        "access history",
        "access log",
        "door event",
        "caller id",
        "notification",
        "notify",
        "suppressed",
    )

    @classmethod
    def _should_redact_key(cls, key: Any) -> bool:
        text = str(key or "").strip().lower().replace("-", "_")
        if not text:
            return False
        # These face fields are central to the issue and do not expose credentials.
        if text in {
            "face_url",
            "faceurl",
            "face_url_filename",
            "face_status",
            "face_last_attempt_at",
            "face_retry_after",
            "has_pin",
            "has_phone",
        }:
            return False
        return any(fragment in text for fragment in cls._SENSITIVE_KEY_FRAGMENTS)

    @classmethod
    def _redact_text(cls, value: str) -> str:
        text = str(value or "")
        text = re.sub(
            r"(?i)([?&](?:authSig|access_token|refresh_token|token|api_key)=)[^&\s]+",
            r"\1<redacted>",
            text,
        )
        text = re.sub(
            r"(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]+",
            r"\1<redacted>",
            text,
        )
        text = re.sub(
            r"(?i)\b((?:password|passwd|pin|token|authorization|authSig)\s*[:=]\s*)[^\s,;]+",
            r"\1<redacted>",
            text,
        )
        text = re.sub(
            r'(?i)("?(?:password|passwd|pin|token|authorization|authSig|phone|license_plate|plate)"?\s*:\s*")[^"]*(")',
            r"\1<redacted>\2",
            text,
        )
        return text

    @classmethod
    def _redact_support_data(cls, value: Any, key: Any = "") -> Any:
        if cls._should_redact_key(key):
            if value in (None, "", [], {}):
                return value
            return "<redacted>"
        if isinstance(value, dict):
            return {str(k): cls._redact_support_data(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [cls._redact_support_data(item, key) for item in value]
        if isinstance(value, tuple):
            return [cls._redact_support_data(item, key) for item in value]
        if isinstance(value, set):
            return sorted(
                (cls._redact_support_data(item, key) for item in value),
                key=lambda item: str(item),
            )
        if isinstance(value, str):
            return cls._redact_text(value)
        return value

    @staticmethod
    def _face_filename_from_url(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        try:
            parsed = urlsplit(text)
            path = unquote(parsed.path or text)
        except Exception:
            path = text
        try:
            return Path(path).name
        except Exception:
            return ""

    @staticmethod
    def _support_face_device_state(
        user_id: str,
        raw_profile: Dict[str, Any],
        devices: Optional[List[Dict[str, Any]]],
    ) -> Dict[str, Any]:
        state = {
            "device_active": False,
            "register_mismatch": False,
            "matched_devices": [],
        }
        if not user_id or not isinstance(devices, list):
            return state

        groups = raw_profile.get("groups") if isinstance(raw_profile, dict) else []
        for dev in devices:
            if not isinstance(dev, dict):
                continue
            if not dev.get("participate_in_sync", True):
                continue
            if not _device_supports_face(dev):
                continue
            if not _groups_overlap(groups, dev.get("sync_groups")):
                continue

            record = None
            for candidate in dev.get("_users") or dev.get("users") or []:
                if not isinstance(candidate, dict):
                    continue
                candidate_key = (
                    normalize_user_id(_user_key(candidate)) or _user_key(candidate)
                )
                if candidate_key == user_id:
                    record = candidate
                    break
            if record is None:
                continue

            device_name = str(dev.get("name") or dev.get("entry_id") or "").strip()
            if device_name:
                state["matched_devices"].append(device_name)
            if _device_face_is_active(record):
                state["device_active"] = True
            if _device_face_registration_mismatch(record):
                state["register_mismatch"] = True

        return state

    @classmethod
    def _users_snapshot(
        cls,
        root: Dict[str, Any],
        *,
        devices: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        users_store = root.get("users_store")
        raw_users: Dict[str, Any] = {}
        if users_store and hasattr(users_store, "all"):
            try:
                raw_users = users_store.all() or {}
            except Exception:
                raw_users = {}

        profiles: List[Dict[str, Any]] = []
        counts = {
            "total": 0,
            "with_face_url": 0,
            "face_pending": 0,
            "face_error": 0,
            "face_active": 0,
            "face_sync_errors": 0,
        }
        for raw_id, raw_profile in sorted(raw_users.items(), key=lambda pair: str(pair[0])):
            if not isinstance(raw_profile, dict):
                continue
            user_id = normalize_user_id(raw_id) or str(raw_id)
            face_url = str(raw_profile.get("face_url") or raw_profile.get("FaceUrl") or "").strip()
            stored_face_status = str(raw_profile.get("face_status") or "").strip().lower()
            try:
                error_count = int(raw_profile.get("face_error_count") or 0)
            except Exception:
                error_count = 0
            device_state = cls._support_face_device_state(user_id, raw_profile, devices)
            face_status = stored_face_status
            if device_state.get("register_mismatch"):
                face_status = "error"
            elif not face_status and device_state.get("device_active"):
                face_status = "active"

            has_face = (
                bool(face_url)
                or face_status in {"active", "pending", "error"}
                or bool(device_state.get("device_active"))
                or bool(device_state.get("register_mismatch"))
            )
            if face_url:
                counts["with_face_url"] += 1
            if face_status == "pending":
                counts["face_pending"] += 1
            if face_status == "error":
                counts["face_error"] += 1
            if face_status == "active":
                counts["face_active"] += 1
            if error_count > 0 or face_status == "error" or device_state.get("register_mismatch"):
                counts["face_sync_errors"] += 1

            profile = {
                "id": user_id,
                "name": raw_profile.get("name") or "",
                "status": raw_profile.get("status") or "",
                "source": raw_profile.get("Source") or raw_profile.get("source") or "",
                "groups": list(raw_profile.get("groups") or []),
                "schedule_name": raw_profile.get("schedule_name") or "",
                "schedule_id": raw_profile.get("schedule_id") or "",
                "access_start": raw_profile.get("access_start") or "",
                "access_end": raw_profile.get("access_end") or "",
                "temporary": bool(raw_profile.get("temporary")),
                "temporary_expires_at": raw_profile.get("temporary_expires_at") or "",
                "temporary_used_at": raw_profile.get("temporary_used_at") or "",
                "remote_enrol_pending": bool(raw_profile.get("remote_enrol_pending")),
                "has_pin": bool(raw_profile.get("pin")),
                "has_phone": bool(raw_profile.get("phone")),
                "face": {
                    "present": has_face,
                    "status": face_status,
                    "stored_status": stored_face_status,
                    "url_present": bool(face_url),
                    "url_filename": cls._face_filename_from_url(face_url),
                    "synced_at": raw_profile.get("face_synced_at") or "",
                    "last_attempt_at": raw_profile.get("face_last_attempt_at") or "",
                    "retry_after": raw_profile.get("face_retry_after") or "",
                    "error_count": error_count,
                    "device_active": bool(device_state.get("device_active")),
                    "register_mismatch": bool(device_state.get("register_mismatch")),
                    "matched_devices": list(device_state.get("matched_devices") or []),
                },
            }
            profiles.append(profile)

        counts["total"] = len(profiles)
        return {"counts": counts, "profiles": profiles}

    @staticmethod
    def _path_label(path: Path) -> str:
        try:
            return str(path)
        except Exception:
            return ""

    @classmethod
    def _face_files_snapshot(cls, hass: HomeAssistant) -> List[Dict[str, Any]]:
        candidates = [
            ("persistent", face_storage_dir(hass)),
            ("legacy_www", _legacy_face_dir(hass)),
            ("component_www", _component_face_dir()),
        ]
        snapshots: List[Dict[str, Any]] = []
        for label, folder in candidates:
            item: Dict[str, Any] = {
                "label": label,
                "path": cls._path_label(folder),
                "exists": False,
                "files": [],
            }
            try:
                item["exists"] = folder.exists()
                if folder.exists() and folder.is_dir():
                    files: List[Dict[str, Any]] = []
                    for child in sorted(folder.iterdir(), key=lambda p: p.name.lower()):
                        if not child.is_file():
                            continue
                        if child.suffix.lower().lstrip(".") not in FACE_FILE_EXTENSIONS:
                            continue
                        try:
                            stat = child.stat()
                            modified = dt.datetime.fromtimestamp(
                                stat.st_mtime, dt.timezone.utc
                            ).isoformat()
                        except Exception:
                            stat = None
                            modified = ""
                        files.append(
                            {
                                "name": child.name,
                                "user_id": normalize_user_id(child.stem) or child.stem,
                                "size_bytes": getattr(stat, "st_size", None),
                                "modified_at": modified,
                            }
                        )
                    item["files"] = files
            except Exception as err:
                item["error"] = str(err)
            snapshots.append(item)
        return snapshots

    @classmethod
    def _sync_queue_snapshot(cls, root: Dict[str, Any]) -> Dict[str, Any]:
        queue = root.get("sync_queue")
        if not queue:
            return {"available": False}

        def _iso(value: Any) -> Optional[str]:
            if isinstance(value, dt.datetime):
                return value.isoformat()
            return None

        return {
            "available": True,
            "active": bool(getattr(queue, "_active", False)),
            "next_sync_eta": _iso(getattr(queue, "next_sync_eta", None)),
            "last_mark": _iso(getattr(queue, "_last_mark", None)),
            "pending_all": bool(getattr(queue, "_pending_all", False)),
            "pending_devices": sorted(str(v) for v in getattr(queue, "_pending_devices", set())),
            "pending_full": bool(getattr(queue, "_pending_full", False)),
            "pending_full_devices": sorted(
                str(v) for v in getattr(queue, "_pending_full_devices", set())
            ),
            "pending_reason_all": getattr(queue, "_pending_reason_all", None),
            "pending_reason_devices": cls._copy_json(
                getattr(queue, "_pending_reason_devices", {})
            ),
        }

    @classmethod
    def _compact_support_value(cls, value: Any, limit: int = SUPPORT_BUNDLE_VALUE_TEXT_LIMIT) -> Any:
        if value in (None, "", [], {}):
            return value
        try:
            text = json.dumps(value, default=str, sort_keys=True)
        except Exception:
            text = str(value)
        if len(text) <= limit:
            return value
        return {
            "_truncated": True,
            "chars": len(text),
            "excerpt": text[: max(0, limit - 3)] + "...",
        }

    @classmethod
    def _support_request_is_relevant(cls, request: Any) -> bool:
        if not isinstance(request, dict):
            return False
        diag_type = str(request.get("diag_type") or "").strip().lower()
        path = str(request.get("path") or request.get("url") or "").strip().lower()
        method = str(request.get("method") or "").strip().upper()

        if diag_type.startswith("upload:face"):
            return True
        if diag_type in {"user:add", "user:set", "user:del", "user:delete", "user:get"}:
            return True
        if any(
            token in path
            for token in (
                "filetool/import",
                "/face/",
                "/api/user/add",
                "/api/user/set",
                "/api/user/del",
                "/api/user/delete",
                "/api/user/get",
            )
        ):
            return True
        if method == "POST" and "face" in path:
            return True

        return False

    @classmethod
    def _slim_support_request(cls, request: Dict[str, Any]) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for key in (
            "timestamp",
            "diag_type",
            "method",
            "path",
            "scheme",
            "port",
            "status",
            "ok",
            "duration_ms",
            "verify_ssl",
        ):
            if key in request:
                out[key] = request.get(key)
        if "payload" in request:
            out["payload"] = cls._compact_support_value(request.get("payload"))
        if "response_excerpt" in request:
            out["response_excerpt"] = cls._compact_support_value(
                request.get("response_excerpt")
            )
        if "error" in request:
            out["error"] = cls._compact_support_value(request.get("error"), 800)
        return out

    @classmethod
    def _filter_support_requests(cls, requests: Any) -> List[Dict[str, Any]]:
        if not isinstance(requests, list):
            return []
        primary: List[Dict[str, Any]] = []
        user_get: List[Dict[str, Any]] = []
        for request in requests:
            if not cls._support_request_is_relevant(request):
                continue
            slim = cls._slim_support_request(request)
            diag_type = str(request.get("diag_type") or "").strip().lower()
            path = str(request.get("path") or request.get("url") or "").strip().lower()
            if diag_type == "user:get" or "/api/user/get" in path:
                user_get.append(slim)
            else:
                primary.append(slim)

        remaining = max(0, SUPPORT_BUNDLE_REQUEST_LIMIT - len(primary))
        selected = (primary + user_get[: min(6, remaining)])[:SUPPORT_BUNDLE_REQUEST_LIMIT]
        return sorted(
            selected,
            key=lambda item: str(item.get("timestamp") or ""),
            reverse=True,
        )

    @classmethod
    def _device_support_snapshot(cls, root: Dict[str, Any]) -> List[Dict[str, Any]]:
        devices: List[Dict[str, Any]] = []
        manager = root.get("sync_manager")
        if not manager:
            return devices
        try:
            device_iter = manager._devices()  # type: ignore[attr-defined]
        except Exception:
            return devices

        for entry_id, coord, api, opts in device_iter:
            try:
                requests = api.recent_requests(SUPPORT_BUNDLE_REQUEST_LIMIT)
            except Exception:
                requests = []
            health = getattr(coord, "health", {}) or {}
            filtered_requests = cls._filter_support_requests(requests)
            devices.append(
                {
                    "entry_id": entry_id,
                    "name": getattr(coord, "display_name", None)
                    or getattr(coord, "device_name", None)
                    or entry_id,
                    "health": cls._copy_json(health),
                    "api": {
                        "host": getattr(api, "host", None),
                        "port": getattr(api, "port", None),
                        "scheme": getattr(api, "scheme", None),
                        "verify_ssl": getattr(api, "verify_ssl", None),
                    },
                    "options": cls._copy_json(opts),
                    "request_count": len(requests) if isinstance(requests, list) else 0,
                    "included_request_count": len(filtered_requests),
                    "recent_requests": filtered_requests,
                }
            )
        return devices

    @classmethod
    def _settings_snapshot(cls, root: Dict[str, Any]) -> Dict[str, Any]:
        settings = root.get("settings_store")
        data = getattr(settings, "data", {}) if settings else {}
        raw = data if isinstance(data, dict) else {}
        snapshot: Dict[str, Any] = {
            "auto_sync_delay_minutes": raw.get("auto_sync_delay_minutes"),
            "face_integrity_enabled": raw.get("face_integrity_enabled"),
            "integrity_interval_minutes": raw.get("integrity_interval_minutes"),
            "diagnostics_history_limit": raw.get("diagnostics_history_limit"),
        }
        updater = root.get("hacs_auto_updater")
        if updater and hasattr(updater, "status"):
            try:
                snapshot["hacs_auto_update_status"] = updater.status()
            except Exception:
                pass
        return snapshot

    @classmethod
    def _read_filtered_log_tail(cls, path: Path) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "path": str(path),
            "exists": False,
            "bytes_read": 0,
            "lines": [],
        }
        try:
            if not path.exists() or not path.is_file():
                return result
            result["exists"] = True
            size = path.stat().st_size
            start = max(0, size - SUPPORT_BUNDLE_LOG_TAIL_BYTES)
            with path.open("rb") as handle:
                handle.seek(start)
                raw = handle.read(SUPPORT_BUNDLE_LOG_TAIL_BYTES)
            result["bytes_read"] = len(raw)
            text = raw.decode("utf-8", errors="replace")
            lines = []
            for line in text.splitlines():
                lowered = line.lower()
                if any(needle in lowered for needle in cls._LOG_EXCLUDE_NEEDLES):
                    continue
                if any(needle in lowered for needle in cls._LOG_NEEDLES):
                    lines.append(cls._redact_text(line))
            result["lines"] = lines[-SUPPORT_BUNDLE_MAX_LOG_LINES:]
        except Exception as err:
            result["error"] = str(err)
        return result

    async def _homeassistant_log_tail(self, hass: HomeAssistant) -> Dict[str, Any]:
        try:
            log_path = Path(hass.config.path("home-assistant.log"))
        except Exception:
            log_path = Path("home-assistant.log")
        try:
            return await hass.async_add_executor_job(self._read_filtered_log_tail, log_path)
        except Exception:
            return self._read_filtered_log_tail(log_path)

    @staticmethod
    def _summary_text(bundle: Dict[str, Any]) -> str:
        metadata = bundle.get("metadata", {}) if isinstance(bundle, dict) else {}
        users = bundle.get("users", {}) if isinstance(bundle, dict) else {}
        counts = users.get("counts", {}) if isinstance(users, dict) else {}
        devices = bundle.get("devices", []) if isinstance(bundle, dict) else []
        log_tail = bundle.get("homeassistant_log_tail", {}) if isinstance(bundle, dict) else {}
        lines = [
            "Akuvox Access Control Support Bundle",
            f"Generated: {metadata.get('generated_at', '')}",
            f"Generated local: {metadata.get('generated_at_local', '')}",
            f"Integration version: {metadata.get('integration_version_label', '')}",
            f"Devices: {len(devices) if isinstance(devices, list) else 0}",
            f"Users: {counts.get('total', 0)}",
            f"Face active: {counts.get('face_active', 0)}",
            f"Face pending: {counts.get('face_pending', 0)}",
            f"Face error: {counts.get('face_error', 0)}",
            f"Profiles with face sync errors: {counts.get('face_sync_errors', 0)}",
            f"Filtered HA log lines: {len(log_tail.get('lines', [])) if isinstance(log_tail, dict) else 0}",
            "",
            "Contents",
            "- Redacted device request diagnostics",
            "- Face file and sync status summary",
            "- Filtered Akuvox/face-related Home Assistant log tail",
        ]
        return "\n".join(lines) + "\n"

    @classmethod
    def _support_bundle_text(cls, bundle: Dict[str, Any]) -> str:
        log_tail = bundle.get("homeassistant_log_tail", {}) if isinstance(bundle, dict) else {}
        log_lines = log_tail.get("lines", []) if isinstance(log_tail, dict) else []
        parts = [
            cls._summary_text(bundle),
            "",
            "=== Redacted device request diagnostics JSON ===",
            json.dumps(bundle, indent=2, sort_keys=True, default=str),
            "",
            "=== Filtered Home Assistant log tail ===",
            "\n".join(str(line) for line in log_lines) if log_lines else "(no matching log lines found)",
            "",
        ]
        return "\n".join(parts)

    async def _build_support_bundle(self, hass: HomeAssistant) -> Dict[str, Any]:
        root = hass.data.get(DOMAIN, {}) or {}
        try:
            state_devices, _ = _serialize_devices(root)
        except Exception:
            state_devices = []
        bundle = {
            "metadata": {
                "generated_at": _now_iso(),
                "generated_at_local": _now_local_iso(),
                "integration_domain": DOMAIN,
                "integration_version": INTEGRATION_VERSION,
                "integration_version_label": INTEGRATION_VERSION_LABEL,
                "python": platform.python_version(),
                "platform": platform.platform(),
            },
            "settings": self._settings_snapshot(root),
            "sync_queue": self._sync_queue_snapshot(root),
            "users": self._users_snapshot(root, devices=state_devices),
            "face_files": self._face_files_snapshot(hass),
            "devices": self._device_support_snapshot(root),
            "homeassistant_log_tail": await self._homeassistant_log_tail(hass),
        }
        return self._redact_support_data(bundle)

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )

        bundle = await self._build_support_bundle(hass)
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
        filename = f"akuvox-support-{stamp}.txt"

        return web.Response(
            text=self._support_bundle_text(bundle),
            content_type="text/plain",
            headers={
                "Content-Disposition": f'inline; filename="{filename}"',
                "Cache-Control": "no-store",
            },
        )


# ========================= Reserve a fresh HA ID =========================
class AkuvoxUIReserveId(HomeAssistantView):
    """
    GET → { ok: true, id: "HAxyz" }
    Pre-allocates the next free HA id with status='pending' and reserved_at.
    """
    url = "/api/akuvox_ac/ui/reserve_id"
    name = "api:akuvox_ac:ui_reserve_id"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}
        users_store = root.get("users_store")
        if not users_store:
            return web.json_response({"ok": False, "error": "users_store not ready"}, status=500)

        try:
            _cleanup_stale_reservations(hass, max_age_minutes=RESERVATION_TTL_MINUTES)
        except Exception as err:
            _LOGGER.debug("Reservation cleanup before reserve failed: %s", err)

        store_data = users_store.data.setdefault("users", {})  # type: ignore[attr-defined]

        reusable = _select_reusable_reservation(store_data)
        if reusable is not None:
            candidate, store_key = reusable
            existing_profile = store_data.get(store_key)
            if isinstance(existing_profile, dict):
                profile = existing_profile
            elif isinstance(existing_profile, Mapping):
                profile = dict(existing_profile)
            else:
                profile = {}
            profile["status"] = "pending"
            profile["reserved_at"] = _now_iso()
            store_data[store_key] = profile
            _prune_inactive_reservations(store_data, keep_key=store_key)
            try:
                await users_store.async_save()  # type: ignore[attr-defined]
            except Exception:
                pass
            return web.json_response({"ok": True, "id": candidate})

        # Find lowest free HA### using local registry only
        try:
            if hasattr(users_store, "next_free_ha_id"):
                candidate = users_store.next_free_ha_id()  # type: ignore[attr-defined]
            else:
                existing: set[str] = set()
                for key in (users_store.all() or {}).keys():
                    canonical = normalize_ha_id(key)
                    if canonical:
                        existing.add(canonical)
                n = 1
                while True:
                    candidate = _ha_id_from_int(n)
                    if candidate not in existing:
                        break
                    n += 1
        except Exception:
            n = 1
            while True:
                candidate = _ha_id_from_int(n)
                try:
                    current = users_store.all()  # type: ignore[attr-defined]
                except Exception:
                    current = {}
                existing_keys: set[str] = set()
                for key in (current or {}).keys():
                    canonical = normalize_ha_id(key)
                    if canonical:
                        existing_keys.add(canonical)
                if candidate not in existing_keys:
                    break
                n += 1

        # Reserve pending profile; set reserved_at
        try:
            if hasattr(users_store, "upsert_profile"):
                await users_store.upsert_profile(candidate, status="pending")
                users_store.data.setdefault("users", {}).setdefault(candidate, {})["reserved_at"] = _now_iso()  # type: ignore[attr-defined]
                await users_store.async_save()  # type: ignore[attr-defined]
            else:
                data = users_store.data  # type: ignore[attr-defined]
                data.setdefault("users", {}).setdefault(candidate, {})["status"] = "pending"
                data["users"][candidate]["reserved_at"] = _now_iso()
                await users_store.async_save()  # type: ignore[attr-defined]
        except Exception:
            pass

        return web.json_response({"ok": True, "id": candidate})


# ========================= NEW: release a reservation =========================
class AkuvoxUIReleaseId(HomeAssistantView):
    """
    POST JSON: { "id": "HA001" }
    If the profile is still an empty reservation (pending, no name/pin/phone/face),
    delete it from the registry.
    """
    url = "/api/akuvox_ac/ui/release_id"
    name = "api:akuvox_ac:ui_release_id"
    requires_auth = False

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}
        users_store = root.get("users_store")
        if not users_store:
            return web.json_response({"ok": False, "error": "users_store not ready"}, status=500)

        try:
            data = await request.json()
        except Exception:
            data = {}
        uid = normalize_ha_id(data.get("id"))
        if not uid:
            return web.json_response({"ok": False, "error": "valid HA id required"}, status=400)

        try:
            all_users = users_store.all() or {}
            prof = all_users.get(uid) or {}
            store_key = uid
            if not prof:
                for candidate_key in all_users.keys():
                    if normalize_ha_id(candidate_key) == uid:
                        prof = all_users.get(candidate_key) or {}
                        store_key = candidate_key
                        break
            if _profile_is_empty_reserved(prof):
                users_store.data.get("users", {}).pop(store_key, None)  # type: ignore[attr-defined]
                await users_store.async_save()  # type: ignore[attr-defined]
                return web.json_response({"ok": True, "released": True})
            return web.json_response({"ok": True, "released": False})
        except Exception as e:
            return web.json_response({"ok": False, "error": str(e)}, status=500)


class AkuvoxUIReservationPing(HomeAssistantView):
    """
    POST JSON: { "id": "HA001" }
    Refreshes reserved_at for empty reservations to keep them alive while the
    add-user page remains open. Returns { ok, active } where active indicates
    whether the reservation is still valid.
    """

    url = "/api/akuvox_ac/ui/reservation_ping"
    name = "api:akuvox_ac:ui_reservation_ping"
    requires_auth = False

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}
        users_store = root.get("users_store")
        if not users_store:
            return web.json_response({"ok": False, "error": "users_store not ready"}, status=500)

        try:
            data = await request.json()
        except Exception:
            data = {}

        uid = normalize_ha_id(data.get("id"))
        if not uid:
            return web.json_response({"ok": False, "error": "valid HA id required"}, status=400)

        store_data = users_store.data.setdefault("users", {})  # type: ignore[attr-defined]
        store_key = uid
        profile = store_data.get(store_key)
        if not profile:
            for candidate_key in list(store_data.keys()):
                if normalize_ha_id(candidate_key) == uid:
                    store_key = candidate_key
                    profile = store_data.get(store_key)
                    break
        if not profile:
            return web.json_response({"ok": True, "active": False})

        if not _profile_is_empty_reserved(profile):
            return web.json_response({"ok": True, "active": False})

        profile = store_data.setdefault(store_key, {})
        profile["reserved_at"] = _now_iso()
        try:
            await users_store.async_save()  # type: ignore[attr-defined]
        except Exception:
            pass
        return web.json_response({"ok": True, "active": True})


# ========================= Face upload =========================
class AkuvoxUIUploadFace(HomeAssistantView):
    """
    POST multipart/form-data:
      - id: HA001 (required)
      - file: image/jpeg (required)

    Saves to config/akuvox_ac/FaceData/<ID>.jpg
    Updates users_store face_url (public URL) and marks status=pending.
    Queues the device update for the next sync cycle.
    """
    url = "/api/akuvox_ac/ui/upload_face"
    name = "api:akuvox_ac:ui_upload_face"
    requires_auth = False

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        has_dashboard_access = _request_can_access_dashboard(hass, request)
        self_service = (
            None if has_dashboard_access else _request_self_service_context(hass, request)
        )
        if not has_dashboard_access and not self_service:
            return _dashboard_access_denied_response()
        root = hass.data.get(DOMAIN, {}) or {}
        impersonation = await _dashboard_impersonation_payload(
            hass,
            request,
            root.get("settings_store") if isinstance(root, dict) else None,
        )
        self_service = _effective_self_service_context(
            hass,
            request,
            root if isinstance(root, dict) else {},
            has_dashboard_access=has_dashboard_access,
            impersonation=impersonation,
        )
        restricted_view = bool(self_service) or (
            has_dashboard_access
            and (
                not _request_is_admin(hass, request)
                or (
                    bool(impersonation.get("active"))
                    and not bool(impersonation.get("is_admin"))
                )
            )
        )

        id_val_raw: Optional[str] = None
        file_bytes: Optional[bytes] = None

        content_type = (request.content_type or "").lower()
        if "multipart" in content_type:
            try:
                data = await request.post()
            except Exception:
                data = {}

            if data:
                # Common HTML <input name="id"/> field
                raw_id = data.get("id")
                if isinstance(raw_id, (str, bytes, bytearray)):
                    id_val = raw_id.decode() if isinstance(raw_id, (bytes, bytearray)) else raw_id
                    id_val_raw = id_val.strip()

                # File uploads arrive as aiohttp.web.FileField instances
                candidate = data.get("file") or data.get("upload") or data.get("image")
                if isinstance(candidate, web.FileField):
                    with candidate.file:
                        try:
                            candidate.file.seek(0)
                        except Exception:
                            pass
                        file_bytes = candidate.file.read()
                elif isinstance(candidate, (bytes, bytearray)):
                    file_bytes = bytes(candidate)

                if file_bytes is not None and not isinstance(file_bytes, (bytes, bytearray)):
                    try:
                        file_bytes = bytes(file_bytes)
                    except Exception:
                        file_bytes = None
        else:
            try:
                data = await request.json()
            except Exception:
                data = {}
            candidate = data.get("id")
            if isinstance(candidate, (str, bytes, bytearray)):
                if isinstance(candidate, (bytes, bytearray)):
                    try:
                        candidate = candidate.decode()
                    except Exception:
                        candidate = ""
                id_val_raw = str(candidate).strip()
            else:
                id_val_raw = str(candidate or "").strip()

        if restricted_view:
            if not self_service:
                return web.json_response(
                    {"ok": False, "error": "linked Akuvox profile not found"},
                    status=403,
                )
            self_user_id = str(self_service.get("user_id") or "").strip()
            requested_id = normalize_user_id(id_val_raw) or str(id_val_raw or "").strip()
            if requested_id and requested_id != self_user_id:
                return web.json_response(
                    {
                        "ok": False,
                        "error": "self-service users can only edit their own profile",
                    },
                    status=403,
                )
            id_val_raw = self_user_id

        id_val = normalize_ha_id(id_val_raw)
        if not id_val:
            return web.json_response(
                {"ok": False, "error": "valid HA user id required (e.g. HA001 or HA-001)"},
                status=400,
            )
        if not file_bytes:
            return web.json_response({"ok": False, "error": "file is required (multipart/form-data)"}, status=400)

        # Save under persistent FaceData folder inside the Home Assistant config
        dest_dir = _persistent_face_dir(hass)
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass
        dest_path = (dest_dir / f"{id_val}.jpg").resolve()
        try:
            dest_path.relative_to(dest_dir)
        except ValueError:
            return web.json_response({"ok": False, "error": "invalid filename"}, status=400)
        try:
            dest_path.write_bytes(file_bytes)
        except Exception as e:
            return web.json_response({"ok": False, "error": f"write failed: {e}"}, status=500)
        try:
            legacy = _legacy_face_candidate(hass, f"{id_val}.jpg")
            if legacy and legacy.exists():
                legacy.unlink()
        except Exception:
            pass

        # Store public URL so intercom can fetch it
        face_url_public = f"{face_base_url(hass, request)}/{id_val}.jpg"

        # Update registry profile and mark pending
        try:
            users_store = root.get("users_store")
            if users_store:
                await users_store.upsert_profile(
                    id_val,
                    face_url=face_url_public,
                    status="pending",
                    face_status="pending",
                    face_synced_at="",
                    remote_enrol_pending=False,
                )
        except Exception:
            pass

        # Queue a sync so FaceUrl is pushed during the next cycle
        queue = root.get("sync_queue")
        if queue:
            try:
                queue.mark_change(None)
            except Exception:
                pass

        if restricted_view and self_service:
            await async_send_user_profile_change_notification(
                hass,
                root,
                user_id=id_val,
                actor_name=str(self_service.get("ha_user_name") or ""),
                changes=["face photo uploaded"],
            )

        return web.json_response({"ok": True, "face_url": face_url_public})


# ========================= Remote enrol trigger (push to phone) =========================
class AkuvoxUIRemoteEnrol(HomeAssistantView):
    """
    POST JSON:
      {
        "id": "HA001",
        "phone_service": "mobile_app_johns_iphone"   # name of notify service (without 'notify.')
      }

    Sends a push notification to the selected HA mobile app with a deep link to the
    enrol page, marks user pending, and preserves face_url if already present.
    Also leaves a persistent notification as a fallback.
    """
    url = "/api/akuvox_ac/ui/remote_enrol"
    name = "api:akuvox_ac:ui_remote_enrol"
    requires_auth = False

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_access_dashboard(hass, request):
            return _dashboard_access_denied_response()
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response(
                {"ok": False, "error": "administrator access required"},
                status=403,
            )
        root = hass.data.get(DOMAIN, {}) or {}

        try:
            data = await request.json()
        except Exception:
            data = {}
        user_id = normalize_ha_id(data.get("id"))
        phone_service = str(data.get("phone_service") or "").strip()
        raw_name = data.get("name")
        provided_name = ""
        if isinstance(raw_name, str):
            provided_name = raw_name.strip()
        elif raw_name not in (None, ""):
            provided_name = str(raw_name).strip()

        if not user_id:
            return web.json_response({"ok": False, "error": "valid HA user id required"}, status=400)
        if not phone_service:
            return web.json_response({"ok": False, "error": "phone_service required"}, status=400)

        users_store = root.get("users_store")
        profile_name = ""
        if users_store:
            try:
                existing = users_store.get(user_id, {}) or {}
            except Exception:
                existing = {}
            candidate = existing.get("name")
            if isinstance(candidate, str):
                profile_name = candidate.strip()
            elif candidate not in (None, ""):
                profile_name = str(candidate).strip()

        display_name = profile_name or provided_name or user_id

        # Construct enrol URL (served from /api/AK_AC)
        params = {"user": user_id}
        if profile_name or provided_name:
            params["name"] = profile_name or provided_name
        enrol_url = f"/akuvox-ac/face-rec?{urlencode(params)}"

        # Push via HA mobile app notify service
        try:
            await hass.services.async_call(
                "notify",
                phone_service,
                {
                    "title": "Akuvox: Face Enrolment",
                    "message": f"Tap To Enrol {display_name}",
                    "data": {
                        "url": enrol_url
                    },
                },
                blocking=False,
            )
        except Exception:
            # Non-fatal; still proceed with persistent notification
            pass

        # Persistent notification fallback
        try:
            if display_name != user_id:
                display_label = f"**{display_name}** ({user_id})"
            else:
                display_label = f"**{user_id}**"
            notify(
                hass,
                f"Face enrolment requested for {display_label}.\n\n"
                "Open enrolment page",
                title="Akuvox: Face Enrolment",
                notification_id=f"akuvox_face_enrol_{user_id}",
            )
        except Exception:
            pass

        # Ensure profile is pending
        if users_store:
            try:
                await users_store.upsert_profile(
                    user_id,
                    status="pending",
                    name=profile_name or provided_name or None,
                    face_status="pending",
                    remote_enrol_pending=True,
                )
            except Exception:
                pass

        # Ensure the change is picked up on the next sync cycle
        queue = root.get("sync_queue")
        if queue:
            try:
                queue.mark_change(None)
            except Exception:
                pass

        return web.json_response({"ok": True, "enrol_url": enrol_url, "name": display_name})


def _guest_settings(root: Dict[str, Any]) -> Optional[Any]:
    settings = root.get("settings_store") if isinstance(root, dict) else None
    if not settings or not isinstance(getattr(settings, "data", None), dict):
        return None
    data = settings.data
    users = data.get("guest_users")
    actions = data.get("guest_actions")
    cameras = data.get("anpr_cameras")
    data["guest_users"] = users if isinstance(users, dict) else {}
    data["guest_actions"] = actions if isinstance(actions, dict) else {}
    custom_toggles = data.get("guest_custom_toggles")
    data["guest_custom_toggles"] = custom_toggles if isinstance(custom_toggles, dict) else {}
    data["anpr_cameras"] = cameras if isinstance(cameras, dict) else {}
    return settings


GUEST_DEVICE_LIMIT = 3


def _normalize_guest_device_metadata(value: Any) -> Dict[str, str]:
    """Keep only bounded, non-secret browser details useful for auditing."""
    source = value if isinstance(value, dict) else {}
    user_agent_value = source.get("user_agent")
    platform_value = source.get("platform")
    language_value = source.get("language")
    user_agent = re.sub(r"[\x00-\x1f\x7f]", "", user_agent_value[:512]) if isinstance(user_agent_value, str) else ""
    platform_name = re.sub(r"[\x00-\x1f\x7f]", "", platform_value[:80]) if isinstance(platform_value, str) else ""
    language = re.sub(r"[^A-Za-z0-9,_-]", "", language_value[:35]) if isinstance(language_value, str) else ""
    ua_lower = user_agent.lower()
    if "iphone" in ua_lower:
        label = "iPhone browser"
    elif "ipad" in ua_lower:
        label = "iPad browser"
    elif "android" in ua_lower:
        label = "Android browser"
    elif "mobile" in ua_lower:
        label = "Mobile browser"
    else:
        label = "Browser"
    return {
        "label": label,
        "user_agent": user_agent,
        "platform": platform_name,
        "language": language,
    }


def _register_guest_device(
    guest: Dict[str, Any],
    device_secret: Any,
    metadata: Any,
    now: dt.datetime,
) -> Dict[str, Any]:
    """Register and approve browsers automatically while enforcing the per-link cap."""
    token = device_secret if isinstance(device_secret, str) else ""
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        return {"status": "invalid"}
    devices = guest.get("devices")
    if not isinstance(devices, dict):
        devices = {}
        guest["devices"] = devices
    device_id = hash_guest_secret(token)
    record = devices.get(device_id)
    if isinstance(record, dict):
        upgraded = record.get("approved") is not True
        record["approved"] = True
        if upgraded:
            record["approved_at"] = now.isoformat()
        record["last_seen"] = now.isoformat()
        return {
            "status": "approved",
            "id": device_id,
            "record": record,
            "created": False,
            "upgraded": upgraded,
        }
    if len(devices) >= GUEST_DEVICE_LIMIT:
        return {"status": "limit"}
    record = {
        **_normalize_guest_device_metadata(metadata),
        "approved": True,
        "approved_at": now.isoformat(),
        "first_seen": now.isoformat(),
        "last_seen": now.isoformat(),
    }
    devices[device_id] = record
    return {
        "status": "approved",
        "id": device_id,
        "record": record,
        "created": True,
    }


def _guest_location_event_fields(location: Any, settings: Any) -> Dict[str, Any]:
    """Return coarse location audit fields; never retain the submitted coordinates."""
    if not isinstance(location, dict):
        return {"LocationStatus": "not shared"}
    try:
        raw_latitude = location.get("latitude")
        raw_longitude = location.get("longitude")
        raw_accuracy = location.get("accuracy")
        if any(isinstance(value, bool) for value in (raw_latitude, raw_longitude, raw_accuracy)):
            raise ValueError
        latitude = float(raw_latitude)
        longitude = float(raw_longitude)
        accuracy = float(raw_accuracy)
        if not all(math.isfinite(value) for value in (latitude, longitude, accuracy)):
            raise ValueError
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180 or not 0 <= accuracy <= 100000:
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        return {"LocationStatus": "unavailable"}
    fields: Dict[str, Any] = {
        "LocationStatus": "captured",
        "LocationSource": "user-shared browser location",
        "LocationAccuracyM": int(round(accuracy / 10) * 10),
    }
    data = getattr(settings, "data", {})
    try:
        property_latitude = float(data.get("guest_property_latitude"))
        property_longitude = float(data.get("guest_property_longitude"))
        radius = float(data.get("guest_geofence_radius_m", 100))
        if not all(math.isfinite(value) for value in (property_latitude, property_longitude, radius)):
            raise ValueError
        if not -90 <= property_latitude <= 90 or not -180 <= property_longitude <= 180 or not 25 <= radius <= 5000:
            raise ValueError
        lat1, lat2 = math.radians(latitude), math.radians(property_latitude)
        delta_lat = lat2 - lat1
        delta_lon = math.radians(property_longitude - longitude)
        haversine = math.sin(delta_lat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(delta_lon / 2) ** 2
        distance = 6_371_000 * 2 * math.atan2(math.sqrt(haversine), math.sqrt(max(0.0, 1 - haversine)))
        fields["LocationDistanceM"] = int(round(distance / 25) * 25)
        fields["LocationRelation"] = (
            "within property area" if distance + accuracy <= radius
            else "outside property area" if distance - accuracy > radius
            else "uncertain near property boundary"
        )
    except (TypeError, ValueError, OverflowError):
        fields["LocationRelation"] = "property location not configured"
    return fields


def _guest_audit_metadata(device: Any, location_fields: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Build bounded event fields from a registered device and coarse location."""
    fields: Dict[str, Any] = {}
    if isinstance(device, dict):
        fields.update({
            "GuestDevice": str(device.get("label") or "Browser")[:80],
            "GuestDeviceId": str(device.get("id") or "")[:16],
            "GuestBrowserUserAgent": str(device.get("user_agent") or "")[:512],
            "GuestBrowserPlatform": str(device.get("platform") or "")[:80],
            "GuestBrowserLanguage": str(device.get("language") or "")[:35],
        })
    if isinstance(location_fields, dict):
        fields.update(location_fields)
    return fields


async def _save_guest_settings(settings: Any) -> None:
    save = getattr(settings, "async_save", None)
    if callable(save):
        await save()


def _guest_session_store(root: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    sessions = root.setdefault("guest_sessions", {})
    if not isinstance(sessions, dict):
        sessions = {}
        root["guest_sessions"] = sessions
    return sessions


def _guest_lockout_timestamp(record: Dict[str, Any], field: str) -> float:
    try:
        return float(record.get(field) or 0)
    except (TypeError, ValueError):
        return 0


async def _record_guest_link_failure(settings: Any, ip_key: str, now: float) -> bool:
    """Persist failures by one-way IP digest and lock out after five misses."""
    lockouts = settings.data.get("guest_ip_lockouts")
    lockouts = lockouts if isinstance(lockouts, dict) else {}
    lockouts = {
        key: record for key, record in lockouts.items()
        if isinstance(record, dict)
        and (
            _guest_lockout_timestamp(record, "locked_until") > now
            or now - _guest_lockout_timestamp(record, "first_failure_at") < 1800
        )
    }
    if ip_key not in lockouts and len(lockouts) >= 2048:
        return False
    record = lockouts.get(ip_key, {})
    first_failure_at = _guest_lockout_timestamp(record, "first_failure_at") or now
    try:
        failures = int(record.get("failures") or 0) if now - first_failure_at < 1800 else 0
    except (TypeError, ValueError):
        failures = 0
    failures += 1
    lockouts[ip_key] = {
        "first_failure_at": first_failure_at if failures > 1 else now,
        "failures": failures,
        "locked_until": now + 1800 if failures >= 5 else 0,
    }
    settings.data["guest_ip_lockouts"] = lockouts
    await _save_guest_settings(settings)
    return True


def _invalidate_guest_sessions(root: Dict[str, Any], user_id: str) -> None:
    sessions = _guest_session_store(root)
    for key, session in list(sessions.items()):
        if isinstance(session, dict) and str(session.get("user_id") or "") == user_id:
            sessions.pop(key, None)


def _invalidate_guest_device_sessions(root: Dict[str, Any], user_id: str, device_id: str) -> None:
    sessions = _guest_session_store(root)
    for key, session in list(sessions.items()):
        if (
            isinstance(session, dict)
            and str(session.get("user_id") or "") == user_id
            and str(session.get("device_id") or "") == device_id
        ):
            sessions.pop(key, None)


def _hikvision_digest_challenge(root: Dict[str, Any], camera_id: str, remote_ip: str) -> web.Response:
    nonces = root.setdefault("anpr_nonces", {})
    if not isinstance(nonces, dict):
        nonces = {}
        root["anpr_nonces"] = nonces
    now = time.time()
    nonces = {key: value for key, value in nonces.items() if value.get("expires_at", 0) > now}
    if len(nonces) >= 512:
        nonces = dict(list(nonces.items())[-511:])
    nonce = secrets.token_hex(24)
    nonces[nonce] = {"camera_id": camera_id, "remote_ip": remote_ip, "expires_at": now + 300, "nonce_count": 0}
    root["anpr_nonces"] = nonces
    response = web.Response(
        status=401,
        text="Digest authentication required",
        headers={
            "WWW-Authenticate": f'Digest realm="Akuvox ANPR", nonce="{nonce}", qop="auth", algorithm=MD5',
            "Cache-Control": "no-store",
        },
    )
    return response


def _guest_external_lights_state(
    hass: HomeAssistant, settings: Any, actions: Set[str]
) -> Optional[str]:
    if not {"external_lights_on", "external_lights_off"}.issubset(actions):
        return None
    configured = getattr(settings, "data", {}).get("guest_actions", {})
    turn_on = sanitize_guest_action_config(configured.get("external_lights_on"))
    turn_off = sanitize_guest_action_config(configured.get("external_lights_off"))
    if not turn_on or not turn_off or turn_on.get("mode") != "service" or turn_off.get("mode") != "service":
        return None
    on_service = turn_on.get("service", "").split(".", 1)
    off_service = turn_off.get("service", "").split(".", 1)
    entity_id = turn_on.get("entity_id", "")
    if (
        len(on_service) != 2
        or len(off_service) != 2
        or on_service[0] not in {"light", "switch"}
        or on_service[0] != off_service[0]
        or on_service[1] != "turn_on"
        or off_service[1] != "turn_off"
        or entity_id != turn_off.get("entity_id")
    ):
        return None
    try:
        state = hass.states.get(entity_id)
    except Exception:
        return None
    value = str(getattr(state, "state", "") or "").strip().lower()
    return value if value in {"on", "off"} else None


def _guest_gate_state(hass: HomeAssistant, settings: Any) -> Optional[str]:
    """Read the configured gate contact; the configured switch is on while open."""
    entity_id = str(getattr(settings, "data", {}).get("guest_gate_state_entity") or "").strip().lower()
    if not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", entity_id):
        return None
    try:
        state = hass.states.get(entity_id)
    except Exception:
        return None
    value = str(getattr(state, "state", "") or "").strip().lower()
    return {"on": "open", "off": "closed"}.get(value)


def _guest_gate_hold_open_active(hass: HomeAssistant, settings: Any) -> bool:
    """Read whether the configured hold-open relay is active."""
    configured = getattr(settings, "data", {}).get("guest_actions", {})
    configured = configured if isinstance(configured, dict) else {}
    config = configured.get("gate_hold_open", {})
    config = config if isinstance(config, dict) else {}
    entity_id = str(config.get("state_entity") or "switch.hold_gate_open").strip().lower()
    if not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", entity_id):
        return False
    try:
        value = str(getattr(hass.states.get(entity_id), "state", "") or "").strip().lower()
    except Exception:
        return False
    if not value or value in {"unknown", "unavailable"}:
        return False
    active_state = str(config.get("active_state") or "on").strip().lower()
    return value == active_state


def _guest_gate_safety_blocked(hass: HomeAssistant, settings: Any) -> bool:
    """Return true only when the beam is blocked and gate-opening relays are inactive."""
    try:
        beam_state = str(getattr(hass.states.get("binary_sensor.gate_beam_input_0"), "state", "") or "").strip().lower()
    except Exception:
        return False
    if beam_state != "off":
        return False

    configured = getattr(settings, "data", {}).get("guest_actions", {})
    configured = configured if isinstance(configured, dict) else {}
    for action in ("gate_open", "gate_hold_open", "pedestrian_open"):
        config = configured.get(action)
        config = config if isinstance(config, dict) else {}
        entity_id = str(config.get("state_entity") or "").strip().lower()
        if not entity_id and action == "gate_hold_open":
            entity_id = "switch.hold_gate_open"
        if not entity_id:
            continue
        if not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", entity_id):
            return False
        try:
            raw_state = str(getattr(hass.states.get(entity_id), "state", "") or "").strip().lower()
        except Exception:
            return False
        if not raw_state or raw_state in {"unknown", "unavailable"}:
            return False
        if raw_state == str(config.get("active_state") or "on").strip().lower():
            return False
    return True


def _guest_custom_toggle_states(hass: HomeAssistant, settings: Any, actions: Set[str]) -> Dict[str, Optional[str]]:
    """Return states only for custom toggles granted in both directions."""
    granted = normalize_guest_grants(actions)
    configured = getattr(settings, "data", {}).get("guest_custom_toggles", {})
    states: Dict[str, Optional[str]] = {}
    if not isinstance(configured, dict):
        return states
    for toggle_id, toggle in configured.items():
        if not isinstance(toggle, dict) or not {
            f"custom_{toggle_id}_on", f"custom_{toggle_id}_off"
        }.issubset(granted):
            continue
        entity_id = str(toggle.get("entity_id") or "")
        try:
            raw_state = str(getattr(hass.states.get(entity_id), "state", "") or "").lower()
        except Exception:
            raw_state = ""
        states[str(toggle_id)] = raw_state if raw_state in {"on", "off"} else None
    return states


def _guest_action_response(
    actions: Set[str], *, hass: Optional[HomeAssistant] = None, settings: Any = None,
    user_name: str = "", access_window: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    window = access_window if isinstance(access_window, dict) else {"active": True, "next_access_at": None}
    access_active = bool(window.get("active"))
    response = {
        "ok": True,
        "page_title": str(getattr(settings, "data", {}).get("guest_page_title") or "Guest access"),
        "user_name": str(user_name or "Guest"),
        "actions": [],
        "access_window": {
            "active": access_active,
            "next_access_at": window.get("next_access_at"),
        },
    }
    custom_toggles = getattr(settings, "data", {}).get("guest_custom_toggles", {}) if settings else {}
    custom_toggles = custom_toggles if isinstance(custom_toggles, dict) else {}
    available_actions = actions if access_active else set()
    for action in sorted(available_actions):
        parts = custom_toggle_action_parts(action)
        if parts:
            toggle_id, _direction = parts
            toggle = custom_toggles.get(toggle_id, {})
            config = sanitize_guest_action_config(getattr(settings, "data", {}).get("guest_actions", {}).get(action)) if settings else None
            label = str(toggle.get("label") or (config or {}).get("label") or toggle_id) if isinstance(toggle, dict) else toggle_id
            response["actions"].append({"id": action, "label": label, "toggle_id": toggle_id, "toggle_label": label})
        elif action in GUEST_ACTION_LABELS:
            response["actions"].append({"id": action, "label": GUEST_ACTION_LABELS[action]})
    if access_active and hass is not None and settings is not None:
        response["external_lights_state"] = _guest_external_lights_state(hass, settings, actions)
        response["custom_toggle_states"] = _guest_custom_toggle_states(hass, settings, actions)
        if actions.intersection({"gate_open", "gate_close", "gate_hold_open", "pedestrian_open"}):
            response["gate_state"] = _guest_gate_state(hass, settings)
            response["gate_safety_blocked"] = _guest_gate_safety_blocked(hass, settings)
            response["gate_hold_open_active"] = (
                "gate_hold_open" in actions and _guest_gate_hold_open_active(hass, settings)
            )
    return response


def _guest_user_is_active(profile: Any, now: Optional[dt.datetime] = None) -> bool:
    if not isinstance(profile, dict) or not profile:
        return False
    if str(profile.get("status") or "active").strip().lower() != "active":
        return False
    today = (now or dt_util.now()).date()
    start = _parse_access_date(profile.get("access_start"))
    end = _parse_access_date(profile.get("access_end"))
    return not (start and start > today) and not (end and end < today)


def _guest_session_ttl(access_window: Dict[str, Any], now: float) -> int:
    """Keep early guest sessions alive until their next access window opens."""
    default_ttl = 1800
    if access_window.get("active") or not access_window.get("next_access_at"):
        return default_ttl
    try:
        next_access = dt.datetime.fromisoformat(str(access_window["next_access_at"]))
        if next_access.tzinfo is None:
            next_access = next_access.replace(tzinfo=dt_util.now().tzinfo)
        return max(default_ttl, int(next_access.timestamp() - now) + default_ttl)
    except (KeyError, TypeError, ValueError, OverflowError):
        return default_ttl


def _guest_access_window(
    profile: Any, root: Dict[str, Any], now: Optional[dt.datetime] = None,
) -> Dict[str, Any]:
    """Return whether a guest may act now and when an inactive window next opens."""
    current = now or dt_util.now()
    if not isinstance(profile, dict) or not profile:
        return {"active": False, "next_access_at": None}
    if str(profile.get("status") or "active").strip().lower() != "active":
        return {"active": False, "next_access_at": None}
    if _normalize_boolish(profile.get("paused")) is True:
        return {"active": False, "next_access_at": None}

    schedule_store = root.get("schedules_store") if isinstance(root, dict) else None
    try:
        schedules = schedule_store.all() if schedule_store else {}
    except Exception:
        schedules = {}
    active = _guest_user_is_active(profile, current) and access_schedule_is_active(profile, schedules, current)
    if active:
        return {"active": True, "next_access_at": None}
    next_start = next_access_schedule_start(profile, schedules, current)
    return {
        "active": False,
        "next_access_at": next_start.isoformat() if next_start else None,
    }


async def _record_guest_page_view(
    hass: HomeAssistant,
    root: Dict[str, Any],
    settings: Any,
    actions: Set[str],
    user_id: str,
    user_name: str,
    *,
    early: bool,
    device: Optional[Dict[str, Any]] = None,
) -> None:
    """Record a successful guest-link page visit without generating notifications."""
    entry_id = ""
    for action in sorted(actions):
        config = sanitize_guest_action_config(settings.data["guest_actions"].get(action))
        if config and config.get("entry_id"):
            entry_id = str(config["entry_id"])
            break
    bucket = root.get(entry_id) if entry_id else None
    coord = bucket.get("coordinator") if isinstance(bucket, dict) else None
    now = dt_util.now().replace(microsecond=0)
    title = f"{user_name} - Guest page opened" + (" early" if early else "")
    device_name = _best_name(coord, bucket) if coord else str((bucket or {}).get("device_name") or "Guest access")
    event = {
        "_source": "guest_page",
        "_skip_notifications": True,
        "_category": "access",
        "_device": device_name,
        "_device_id": entry_id,
        "_key": f"guest-page:{entry_id}:{user_id}:{time.time_ns()}",
        "entry_id": entry_id,
        "timestamp": now.isoformat(),
        "DateTime": now.isoformat(),
        "Date": now.date().isoformat(),
        "Time": now.strftime("%H:%M:%S"),
        "Device": device_name,
        "Event": title,
        "Description": title,
        "Type": "Guest page opened",
        "AccessMethod": "Guest link",
        "Result": "Guest Page Opened",
        "Status": "Guest Page Opened",
        "UserID": user_id,
        "User": user_name,
        "UserName": user_name,
        "Name": user_name,
        "TriggeredBy": user_name,
    }
    event.update(_guest_audit_metadata(device))
    _ingest_history_event(hass, event)
    if coord:
        try:
            await coord.async_handle_manual_event(dict(event))
        except Exception as err:
            _LOGGER.debug("Could not publish guest page visit for %s (%s)", user_id, type(err).__name__)


async def _record_guest_action(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    entry_id: str,
    user_id: str,
    user_name: str,
    action: str,
    action_label: str = "",
    event_metadata: Optional[Dict[str, Any]] = None,
) -> None:
    bucket = root.get(entry_id) if entry_id else None
    coord = bucket.get("coordinator") if isinstance(bucket, dict) else None
    if not coord:
        raise RuntimeError("configured Akuvox device is unavailable")
    now = dt_util.now().replace(microsecond=0)
    label = action_label or GUEST_ACTION_LABELS.get(action) or "used a guest control"
    title = f"{user_name} {label}"
    event = {
        "_source": "guest_control",
        "GuestAction": action,
        "_skip_notifications": action in {"external_lights_on", "external_lights_off"}
        or bool(custom_toggle_action_parts(action)),
        "_category": "access",
        "_device": _best_name(coord, bucket),
        "_device_id": entry_id,
        "_key": f"guest-control:{entry_id}:{user_id}:{action}:{now.timestamp()}",
        "entry_id": entry_id,
        "timestamp": now.isoformat(),
        "DateTime": now.isoformat(),
        "Date": now.date().isoformat(),
        "Time": now.strftime("%H:%M:%S"),
        "Device": _best_name(coord, bucket),
        "Event": title,
        "Description": title,
        "Type": "Third-party control",
        "AccessMethod": "Guest link",
        "AccessType": "Home Assistant",
        "Result": "Access Granted",
        "AccessResult": "Access Granted",
        "Status": "Access Granted",
        "UserID": user_id,
        "User": user_name,
        "UserName": user_name,
        "Name": user_name,
        "TriggeredBy": user_name,
    }
    if isinstance(event_metadata, dict):
        event.update(event_metadata)
    _ingest_history_event(hass, event)
    await coord.async_handle_manual_event(dict(event))


def async_listen_for_home_assistant_gate_actions(hass: HomeAssistant):
    """Record configured gate service calls made outside this integration's UI.

    Home Assistant dashboard cards and HomeKit can invoke the same configured
    service directly. Those calls do not pass through the integration's guest
    action handler or necessarily create an Akuvox door-log record.
    """
    root = hass.data.setdefault(DOMAIN, {})

    async def _handle_service_call(event):
        event_data = getattr(event, "data", {})
        if not isinstance(event_data, dict):
            return

        context = getattr(event, "context", None)
        context_id = str(getattr(context, "id", "") or "").strip()
        now_monotonic = time.monotonic()
        suppressed = root.get("_guest_action_service_contexts")
        if isinstance(suppressed, dict):
            for key, expires_at in list(suppressed.items()):
                if not isinstance(expires_at, (int, float)) or expires_at <= now_monotonic:
                    suppressed.pop(key, None)
            if context_id and context_id in suppressed:
                suppressed.pop(context_id, None)
                return

        domain = str(event_data.get("domain") or "").strip().lower()
        service_name = str(event_data.get("service") or "").strip().lower()
        if not domain or not service_name:
            return
        called_service = f"{domain}.{service_name}"

        def _entity_ids(value: Any) -> Set[str]:
            if isinstance(value, str):
                return {item.strip().lower() for item in value.split(",") if item.strip()}
            if isinstance(value, (list, tuple, set)):
                return {item.strip().lower() for item in value if isinstance(item, str) and item.strip()}
            return set()

        service_data = event_data.get("service_data")
        service_data = service_data if isinstance(service_data, dict) else {}
        target = event_data.get("target")
        target = target if isinstance(target, dict) else {}
        called_entities = _entity_ids(service_data.get("entity_id")) | _entity_ids(target.get("entity_id"))
        if not called_entities:
            return

        settings = root.get("settings_store")
        configured = getattr(settings, "data", {}).get("guest_actions", {}) if settings else {}
        if not isinstance(configured, dict):
            return

        action_labels = {
            "gate_open": "Gate open requested",
            "gate_hold_open": "Gate hold-open requested",
            "pedestrian_open": "Pedestrian gate open requested",
            "gate_close": "Gate close requested",
        }
        matched = []
        for action, event_label in action_labels.items():
            config = sanitize_guest_action_config(configured.get(action))
            if not config or config.get("mode") != "service":
                continue
            configured_entity = str(config.get("entity_id") or "").strip().lower()
            if not configured_entity or configured_entity not in called_entities:
                continue
            if str(config.get("service") or "").strip().lower() != called_service:
                continue
            matched.append((action, event_label, config))

        if not matched:
            return

        user_id, user_name = _context_user_identity(hass, context)
        timestamp = dt_util.now().replace(microsecond=0)
        context_key = context_id or str(event_data.get("service_call_id") or "")
        for action, event_label, config in matched:
            entry_id = str(config.get("entry_id") or "")
            bucket = root.get(entry_id)
            coord = bucket.get("coordinator") if isinstance(bucket, dict) else None
            device_name = str(getattr(coord, "device_name", "") or entry_id or "Akuvox device")
            actor = user_name or "HA User"
            event = {
                "_source": "home_assistant_service",
                "_category": "access",
                "_device": device_name,
                "_device_id": entry_id,
                "_key": f"ha-service:{context_key}:{action}" if context_key else f"ha-service:{entry_id}:{action}:{timestamp.timestamp()}",
                "entry_id": entry_id,
                "timestamp": timestamp.isoformat(),
                "DateTime": timestamp.isoformat(),
                "Date": timestamp.date().isoformat(),
                "Time": timestamp.strftime("%H:%M:%S"),
                "Device": device_name,
                "Event": f"{event_label} by {actor} via Home Assistant",
                "Description": f"{event_label} by {actor} via Home Assistant",
                "Type": "Home Assistant service call",
                "AccessMethod": "Home Assistant",
                "Result": "Service call requested",
                "Status": "Service call requested",
                "UserID": user_id,
                "User": actor,
                "UserName": actor,
                "Name": actor,
                "TriggeredBy": actor,
                "GuestAction": action,
            }
            _ingest_history_event(hass, event)

    return hass.bus.async_listen("call_service", _handle_service_call)


async def _record_anpr_departure(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    entry_id: str,
    user_id: str,
    user_name: str,
    camera_name: str,
) -> None:
    """Record a recognized exit without activating the entrance relay."""
    bucket = root.get(entry_id) if entry_id else None
    coord = bucket.get("coordinator") if isinstance(bucket, dict) else None
    if not coord:
        raise RuntimeError("configured Akuvox device is unavailable")
    now = dt_util.now().replace(microsecond=0)
    title = f"{user_name} left"
    event = {
        "_source": "hikvision_anpr",
        "_category": "access",
        "_device": camera_name,
        "_device_id": entry_id,
        "_key": f"anpr:{camera_name}:{user_id}:left:{now.timestamp()}",
        "entry_id": entry_id,
        "timestamp": now.isoformat(),
        "DateTime": now.isoformat(),
        "Date": now.date().isoformat(),
        "Time": now.strftime("%H:%M:%S"),
        "Device": camera_name,
        "Event": title,
        "Description": title,
        "Type": "ANPR departure",
        "AccessMethod": "License plate recognition",
        "AccessType": "Hikvision ANPR",
        "Result": "Vehicle Left",
        "AccessResult": "Vehicle Left",
        "Status": "Vehicle Left",
        "UserID": user_id,
        "User": user_name,
        "UserName": user_name,
        "Name": user_name,
    }
    _ingest_history_event(hass, event)
    await coord.async_handle_manual_event(dict(event))


async def _execute_configured_guest_action(
    hass: HomeAssistant,
    root: Dict[str, Any],
    *,
    config: Dict[str, str],
    user_id: str,
    user_name: str,
    context: Any = None,
    event_metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    action = config["action"]
    if config["mode"] == "akuvox":
        return await async_open_gate(
            hass, root, entry_id=config["entry_id"], relay_number=config["relay"],
            triggered_by_id=user_id, triggered_by_name=user_name,
            event_label=f"{user_name} {GUEST_ACTION_LABELS[action]}",
            event_metadata=event_metadata,
        )
    domain, service_name = config["service"].split(".", 1)
    context_id = str(getattr(context, "id", "") or "").strip()
    if context_id:
        suppressed = root.setdefault("_guest_action_service_contexts", {})
        if isinstance(suppressed, dict):
            suppressed[context_id] = time.monotonic() + 60
    await hass.services.async_call(
        domain,
        service_name,
        {"entity_id": config["entity_id"]},
        blocking=True,
        context=context,
    )
    await _record_guest_action(
        hass, root, entry_id=config["entry_id"],
        user_id=user_id, user_name=user_name, action=action,
        action_label=(
            f"turned {config['label']} {'on' if action.endswith('_on') else 'off'}"
            if custom_toggle_action_parts(action) else ""
        ),
        event_metadata=event_metadata,
    )
    return {"ok": True, "entry_id": config["entry_id"]}


def _dashboard_guest_controls(
    hass: HomeAssistant,
    request: web.Request,
    root: Dict[str, Any],
    self_service: Optional[Dict[str, Any]],
) -> List[Dict[str, str]]:
    settings = _guest_settings(root)
    if not settings:
        return []
    if _request_is_admin(hass, request):
        allowed = set(settings.data["guest_actions"])
    elif self_service:
        user_id = str(self_service.get("user_id") or "")
        guest_user = settings.data["guest_users"].get(user_id, {})
        profile = root.get("users_store").get(user_id, {}) if root.get("users_store") else {}
        if not isinstance(guest_user, dict) or not guest_user.get("enabled") or not _guest_access_window(profile, root)["active"]:
            return []
        allowed = normalize_guest_grants(guest_user.get("actions"))
    else:
        return []
    controls = []
    for action in sorted(allowed):
        config = sanitize_guest_action_config(settings.data["guest_actions"].get(action))
        if not config:
            continue
        parts = custom_toggle_action_parts(action)
        if parts:
            toggle_id, direction = parts
            on_id, off_id = f"custom_{toggle_id}_on", f"custom_{toggle_id}_off"
            if direction != "on" or not {on_id, off_id}.issubset(allowed):
                continue
            toggle = settings.data.get("guest_custom_toggles", {}).get(toggle_id, {})
            label = str(toggle.get("label") or config.get("label") or toggle_id) if isinstance(toggle, dict) else toggle_id
            state = _guest_custom_toggle_states(hass, settings, allowed).get(toggle_id)
            controls.append({"id": on_id, "off_id": off_id, "label": label, "toggle_id": toggle_id, "toggle_label": label, "state": state})
        elif action in GUEST_ACTION_LABELS:
            controls.append({"id": action, "label": GUEST_ACTION_LABELS[action]})
    return controls


def _anpr_user_is_allowed_for_device(
    profile: Dict[str, Any], root: Dict[str, Any], entry_id: str, settings: Any
) -> bool:
    if not _guest_user_is_active(profile) or _normalize_boolish(profile.get("paused")) is True:
        return False
    if str(profile.get("schedule_id") or "").strip() == "1002" or str(
        profile.get("schedule_name") or ""
    ).strip().lower() == "no access":
        return False
    try:
        credential_prompts = settings.get_credential_prompts()
    except Exception:
        credential_prompts = {}
    if not isinstance(credential_prompts, dict) or not credential_prompts.get("anpr"):
        return False
    bucket = root.get(entry_id)
    if not isinstance(bucket, dict):
        return False
    opts = bucket.get("options") or {}
    if not isinstance(opts, dict) or not opts.get("participate_in_sync", True):
        return False
    if not _groups_overlap(profile.get("groups"), opts.get("sync_groups") or ["Default"]):
        return False
    schedule_store = root.get("schedules_store")
    try:
        schedules = schedule_store.all() if schedule_store else {}
    except Exception:
        schedules = {}
    return access_schedule_is_active(profile, schedules, dt_util.now())


class AkuvoxGuestPage(HomeAssistantView):
    """Small public page for scoped third-party controls."""

    url = "/akuvox-ac/guest"
    name = "akuvox_ac:guest_page"
    requires_auth = False

    async def get(self, request: web.Request):
        page = STATIC_ROOT / "guest_access.html"
        if not page.is_file():
            raise web.HTTPNotFound()
        response = web.FileResponse(page)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        return response


class AkuvoxGuestAdmin(HomeAssistantView):
    """Admin-only provisioning for per-person guest links and camera webhooks."""

    url = "/api/akuvox_ac/guest-admin"
    name = "api:akuvox_ac:guest_admin"
    requires_auth = False

    async def post(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        origin = request.headers.get("Origin")
        if origin and origin != f"{request.scheme}://{request.host}":
            return web.json_response({"ok": False, "error": "request origin rejected"}, status=403)
        if not _request_can_manage_dashboard_access(request, hass):
            return web.json_response({"ok": False, "error": "administrator access required"}, status=403)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            return web.json_response({"ok": False, "error": "invalid request"}, status=400)
        root = hass.data.get(DOMAIN, {}) or {}
        settings = _guest_settings(root)
        users_store = root.get("users_store")
        if not settings or not users_store:
            return web.json_response({"ok": False, "error": "integration is not ready"}, status=503)
        op = str(payload.get("operation") or "").strip()
        users = settings.data["guest_users"]
        if op in {"approve_device", "revoke_device"}:
            user_id = normalize_user_id(payload.get("user_id"))
            device_id = str(payload.get("device_id") or "").strip().lower()
            guest = users.get(user_id, {}) if user_id else {}
            devices = guest.get("devices") if isinstance(guest, dict) else None
            if not isinstance(devices, dict) or not re.fullmatch(r"[a-f0-9]{64}", device_id):
                return web.json_response({"ok": False, "error": "Guest device not found."}, status=404)
            device = devices.get(device_id)
            if not isinstance(device, dict):
                return web.json_response({"ok": False, "error": "Guest device not found."}, status=404)
            if op == "approve_device":
                device["approved"] = True
                device["approved_at"] = dt_util.now().isoformat()
            else:
                devices.pop(device_id, None)
                _invalidate_guest_device_sessions(root, user_id, device_id)
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})
        if op == "set_custom_toggle":
            toggle_id = str(payload.get("toggle_id") or "").strip().lower()
            label = re.sub(r"\s+", " ", str(payload.get("label") or "").strip())
            entity_id = str(payload.get("entity_id") or "").strip().lower()
            entry_id = str(payload.get("entry_id") or "").strip()
            if not re.fullmatch(r"[a-z0-9][a-z0-9_]{0,31}", toggle_id):
                return web.json_response({"ok": False, "error": "Toggle ID must use 1–32 lowercase letters, numbers or underscores."}, status=400)
            if not 1 <= len(label) <= 48 or not re.fullmatch(r"(?:light|switch)\.[a-z0-9_]+", entity_id):
                return web.json_response({"ok": False, "error": "Enter a name and a Home Assistant light or switch entity."}, status=400)
            previous_toggle = settings.data["guest_custom_toggles"].get(toggle_id)
            if isinstance(previous_toggle, dict) and previous_toggle.get("label") != label:
                return web.json_response({"ok": False, "error": "That button ID is already used. Choose a different button name."}, status=409)
            if not isinstance(root.get(entry_id), dict):
                return web.json_response({"ok": False, "error": "Choose a configured Akuvox device."}, status=400)
            actions = settings.data["guest_actions"]
            on_id, off_id = f"custom_{toggle_id}_on", f"custom_{toggle_id}_off"
            domain = entity_id.split(".", 1)[0]
            on_config = sanitize_guest_action_config({
                "action": on_id, "mode": "service", "service": f"{domain}.turn_on",
                "entity_id": entity_id, "entry_id": entry_id, "label": label,
            })
            off_config = sanitize_guest_action_config({
                "action": off_id, "mode": "service", "service": f"{domain}.turn_off",
                "entity_id": entity_id, "entry_id": entry_id, "label": label,
            })
            if not on_config or not off_config:
                return web.json_response({"ok": False, "error": "Invalid custom toggle configuration."}, status=400)
            actions[on_id], actions[off_id] = on_config, off_config
            settings.data.setdefault("guest_custom_toggles", {})[toggle_id] = {
                "label": label, "entity_id": entity_id, "entry_id": entry_id,
            }
            await _save_guest_settings(settings)
            return web.json_response({"ok": True, "toggle": {"id": toggle_id, "label": label, "entity_id": entity_id}})
        if op == "remove_custom_toggle":
            toggle_id = str(payload.get("toggle_id") or "").strip().lower()
            if not re.fullmatch(r"[a-z0-9][a-z0-9_]{0,31}", toggle_id):
                return web.json_response({"ok": False, "error": "Invalid toggle ID."}, status=400)
            settings.data.get("guest_custom_toggles", {}).pop(toggle_id, None)
            removed = {f"custom_{toggle_id}_on", f"custom_{toggle_id}_off"}
            for action in removed:
                settings.data["guest_actions"].pop(action, None)
            for user_id, guest_user in users.items():
                if not isinstance(guest_user, dict):
                    continue
                guest_user["actions"] = sorted(normalize_guest_grants(guest_user.get("actions")) - removed)
                _invalidate_guest_sessions(root, str(user_id))
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})
        if op in {"create_link", "set_grants", "revoke_link", "get_link"}:
            user_id = normalize_user_id(payload.get("user_id"))
            profile = users_store.get(user_id, {}) if user_id else {}
            if not user_id or not isinstance(profile, dict) or not profile:
                return web.json_response({"ok": False, "error": "known user id required"}, status=400)
            if op == "get_link":
                existing = users.get(user_id, {})
                existing = existing if isinstance(existing, dict) else {}
                secret = str(existing.get("secret") or "")
                user_key = str(existing.get("user_key") or "")
                if not existing.get("enabled") or not existing.get("secret_hash"):
                    return web.json_response({"ok": False, "error": "guest link is not active"}, status=404)
                if not secret or not verify_guest_secret(secret, str(existing.get("secret_hash") or "")):
                    return web.json_response({"ok": True, "available": False, "rotation_required": True})
                if existing.get("user_hash") and (
                    not user_key or not verify_guest_secret(user_key, str(existing.get("user_hash") or ""))
                ):
                    return web.json_response({"ok": True, "available": False, "rotation_required": True})
                try:
                    public_base = get_url(
                        hass, allow_internal=False, allow_external=True, allow_cloud=True,
                        allow_ip=False, prefer_external=True, prefer_cloud=True, require_ssl=True,
                    ).rstrip("/")
                    parsed_public_base = urlsplit(public_base)
                    if parsed_public_base.scheme != "https" or not parsed_public_base.hostname:
                        raise ValueError("A public HTTPS address is required")
                except Exception:
                    return web.json_response(
                        {"ok": False, "error": "Configure a public external HTTPS address, such as Home Assistant Cloud, before retrieving guest links."},
                        status=400,
                    )
                fragment = f"{user_key}.{secret}" if user_key else secret
                return web.json_response({"ok": True, "available": True, "url": f"{public_base}/akuvox-ac/guest#{fragment}"})
            if op == "create_link":
                requested_actions = normalize_guest_grants(payload.get("actions", []))
                if not requested_actions:
                    return web.json_response(
                        {"ok": False, "error": "Select at least one action for this user before creating a guest link."},
                        status=400,
                    )
                configured_actions = settings.data["guest_actions"]
                ready_actions = {
                    action
                    for action in requested_actions
                    if (action_config := sanitize_guest_action_config(configured_actions.get(action)))
                    and isinstance(root.get(action_config["entry_id"]), dict)
                }
                if ready_actions != requested_actions:
                    return web.json_response(
                        {
                            "ok": False,
                            "error": "Configure each selected action in Global guest action setup before creating this link.",
                        },
                        status=400,
                    )
                try:
                    public_base = get_url(
                        hass,
                        allow_internal=False,
                        allow_external=True,
                        allow_cloud=True,
                        allow_ip=False,
                        prefer_external=True,
                        prefer_cloud=True,
                        require_ssl=True,
                    ).rstrip("/")
                    parsed_public_base = urlsplit(public_base)
                    if parsed_public_base.scheme != "https" or not parsed_public_base.hostname:
                        raise ValueError("A public HTTPS address is required")
                except Exception:
                    return web.json_response(
                        {
                            "ok": False,
                            "error": "Configure a public external HTTPS address, such as Home Assistant Cloud (Nabu Casa), before creating guest links.",
                        },
                        status=400,
                    )
            if op == "set_grants":
                existing = users.get(user_id, {})
                existing = existing if isinstance(existing, dict) else {}
                requested_actions = normalize_guest_grants(payload.get("actions"))
                configured_actions = settings.data["guest_actions"]
                ready_actions = {
                    action for action in requested_actions
                    if (action_config := sanitize_guest_action_config(configured_actions.get(action)))
                    and isinstance(root.get(action_config["entry_id"]), dict)
                }
                if ready_actions != requested_actions:
                    return web.json_response({"ok": False, "error": "Configure both actions for each ON/OFF button before granting access."}, status=400)
                existing["actions"] = sorted(requested_actions)
                existing["enabled"] = bool(existing.get("secret_hash"))
                users[user_id] = existing
                _invalidate_guest_sessions(root, user_id)
                await _save_guest_settings(settings)
                return web.json_response({"ok": True})
            if op == "revoke_link":
                users.pop(user_id, None)
                _invalidate_guest_sessions(root, user_id)
                await _save_guest_settings(settings)
                return web.json_response({"ok": True})
            secret = new_guest_secret()
            user_key = new_guest_secret()
            existing = users.get(user_id, {})
            existing = existing if isinstance(existing, dict) else {}
            existing.update({
                "user_hash": hash_guest_secret(user_key),
                "user_key": user_key,
                "secret_hash": hash_guest_secret(secret),
                "secret": secret,
                "enabled": True,
                "devices": {},
            })
            existing["actions"] = sorted(requested_actions)
            users[user_id] = existing
            _invalidate_guest_sessions(root, user_id)
            await _save_guest_settings(settings)
            return web.json_response({"ok": True, "url": f"{public_base}/akuvox-ac/guest#{user_key}.{secret}"})

        if op == "set_action_config":
            raw_config = payload.get("config")
            if isinstance(raw_config, dict) and custom_toggle_action_parts(raw_config.get("action")):
                return web.json_response({"ok": False, "error": "Use the custom toggle setup to update both ON and OFF actions together."}, status=400)
            config = sanitize_guest_action_config(raw_config)
            if not config or not isinstance(root.get(config["entry_id"]), dict):
                return web.json_response({"ok": False, "error": "invalid action configuration"}, status=400)
            settings.data["guest_actions"][config["action"]] = config
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "set_gate_state_sensor":
            entity_id = str(payload.get("entity_id") or "").strip().lower()
            if entity_id and not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", entity_id):
                return web.json_response({"ok": False, "error": "Enter a valid Home Assistant entity, such as switch.close_gate."}, status=400)
            settings.data["guest_gate_state_entity"] = entity_id
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "set_guest_page_title":
            title = re.sub(r"\s+", " ", str(payload.get("title") or "").strip())
            if len(title) > 100:
                return web.json_response({"ok": False, "error": "The guest page title must be 100 characters or fewer."}, status=400)
            settings.data["guest_page_title"] = title or "Guest access"
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "set_guest_location_settings":
            latitude_raw = str(payload.get("latitude") or "").strip()
            longitude_raw = str(payload.get("longitude") or "").strip()
            if not latitude_raw and not longitude_raw:
                settings.data.pop("guest_property_latitude", None)
                settings.data.pop("guest_property_longitude", None)
                settings.data.pop("guest_geofence_radius_m", None)
                await _save_guest_settings(settings)
                return web.json_response({"ok": True})
            try:
                latitude = float(latitude_raw)
                longitude = float(longitude_raw)
                radius = int(payload.get("radius_m", 100))
                if (
                    not math.isfinite(latitude) or not math.isfinite(longitude)
                    or not -90 <= latitude <= 90 or not -180 <= longitude <= 180
                    or not 25 <= radius <= 5000
                ):
                    raise ValueError
            except (TypeError, ValueError, OverflowError):
                return web.json_response(
                    {"ok": False, "error": "Enter valid coordinates and a radius from 25 to 5000 metres."},
                    status=400,
                )
            settings.data["guest_property_latitude"] = latitude
            settings.data["guest_property_longitude"] = longitude
            settings.data["guest_geofence_radius_m"] = radius
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "reset_guest_lockouts":
            settings.data["guest_ip_lockouts"] = {}
            root.pop("guest_auth_attempts", None)
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "remove_action_config":
            action = str(payload.get("action") or "")
            if action not in ALLOWED_GUEST_ACTIONS:
                return web.json_response({"ok": False, "error": "unknown action"}, status=400)
            settings.data["guest_actions"].pop(action, None)
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "create_camera":
            camera_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(payload.get("camera_id") or ""))[:48]
            entry_id = str(payload.get("entry_id") or "").strip()
            manufacturer = str(payload.get("manufacturer") or "hikvision").strip().lower()
            display_name = re.sub(r"\s+", " ", str(payload.get("display_name") or camera_id)).strip()[:100]
            front_is_arrival = payload.get("front_is_arrival", True)
            if not camera_id or not entry_id or not isinstance(root.get(entry_id), dict):
                return web.json_response({"ok": False, "error": "valid camera id and Akuvox device required"}, status=400)
            if manufacturer != "hikvision":
                return web.json_response({"ok": False, "error": "unsupported ANPR manufacturer"}, status=400)
            if not isinstance(front_is_arrival, bool):
                return web.json_response({"ok": False, "error": "plate direction mapping must be selected"}, status=400)
            try:
                remote_ip = normalize_ip_address(payload.get("remote_ip"))
            except ValueError:
                return web.json_response({"ok": False, "error": "camera IP address is invalid"}, status=400)
            username = "ak_" + secrets.token_hex(6)
            password = secrets.token_urlsafe(16)
            realm = "Akuvox ANPR"
            settings.data["anpr_cameras"][camera_id] = {
                "username": username,
                "digest_ha1": hikvision_digest_ha1(username, realm, password),
                "realm": realm,
                "entry_id": entry_id,
                "enabled": True,
                "remote_ip": remote_ip,
                "display_name": display_name or camera_id,
                "manufacturer": manufacturer,
                "front_is_arrival": front_is_arrival,
                "last_seen": "",
            }
            await _save_guest_settings(settings)
            return web.json_response({"ok": True, "webhook_path": f"/api/akuvox_ac/anpr/{camera_id}", "authentication_method": "MD5digest", "username": username, "password": password})

        if op == "set_camera_mapping":
            camera_id = str(payload.get("camera_id") or "")
            camera = settings.data["anpr_cameras"].get(camera_id)
            if not isinstance(camera, dict) or not camera.get("enabled"):
                return web.json_response({"ok": False, "error": "ANPR camera not found"}, status=404)
            if not isinstance(payload.get("front_is_arrival"), bool):
                return web.json_response({"ok": False, "error": "plate direction mapping must be selected"}, status=400)
            camera["front_is_arrival"] = payload["front_is_arrival"]
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})

        if op == "revoke_camera":
            camera_id = str(payload.get("camera_id") or "")
            settings.data["anpr_cameras"].pop(camera_id, None)
            await _save_guest_settings(settings)
            return web.json_response({"ok": True})
        return web.json_response({"ok": False, "error": "unknown operation"}, status=400)


class AkuvoxGuestSession(HomeAssistantView):
    """Exchange a fragment-only guest secret for a short-lived cookie."""

    url = "/api/akuvox_ac/guest/session"
    name = "api:akuvox_ac:guest_session"
    requires_auth = False

    async def get(self, request: web.Request):
        if not request.secure:
            return web.json_response({"ok": False, "error": "guest access requires HTTPS"}, status=403)
        hass: HomeAssistant = request.app["hass"]
        root = hass.data.get(DOMAIN, {}) or {}
        settings = _guest_settings(root)
        raw_session = request.cookies.get("akuvox_guest_session", "")
        session = _guest_session_store(root).get(hash_guest_secret(raw_session)) if raw_session else None
        if not settings or not isinstance(session, dict) or session.get("expires_at", 0) <= time.time():
            return web.json_response({"ok": False, "error": "guest session expired"}, status=401)
        grants = normalize_guest_grants(session.get("actions"))
        current_user = settings.data["guest_users"].get(str(session.get("user_id") or ""), {})
        if not isinstance(current_user, dict) or not current_user.get("enabled"):
            return web.json_response({"ok": False, "error": "guest link revoked"}, status=401)
        device_id = str(session.get("device_id") or "")
        device_record = current_user.get("devices", {}).get(device_id) if isinstance(current_user.get("devices"), dict) else None
        if not isinstance(device_record, dict) or device_record.get("approved") is not True:
            return web.json_response({"ok": False, "error": "device approval required"}, status=401)
        grants &= normalize_guest_grants(current_user.get("actions"))
        grants = {item for item in grants if item in settings.data["guest_actions"]}
        user_id = str(session.get("user_id") or "")
        profile = root.get("users_store").get(user_id, {}) if root.get("users_store") else {}
        profile = profile if isinstance(profile, dict) else {}
        access_window = _guest_access_window(profile, root)
        if not access_window["active"] and not access_window["next_access_at"]:
            return web.json_response({"ok": False, "error": "user access is not currently available"}, status=403)
        response = web.json_response(_guest_action_response(
            grants, hass=hass, settings=settings,
            user_name=str(profile.get("name") or user_id),
            access_window=access_window,
        ))
        if str(getattr(request, "query", {}).get("page_view") or "") == "1":
            await _record_guest_page_view(
                hass, root, settings, grants, user_id,
                str(profile.get("name") or user_id), early=not access_window["active"],
                device={"id": device_id, **device_record},
            )
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    async def post(self, request: web.Request):
        if not request.secure:
            return web.json_response({"ok": False, "error": "guest access requires HTTPS"}, status=403)
        content_length = getattr(request, "content_length", None)
        if content_length is not None and content_length > 4096:
            return web.json_response({"ok": False, "error": "guest request is too large"}, status=413)
        hass: HomeAssistant = request.app["hass"]
        root = hass.data.setdefault(DOMAIN, {})
        settings = _guest_settings(root)
        if not settings:
            return web.json_response({"ok": False, "error": "guest access is unavailable"}, status=503)
        now = time.time()
        remote = str(getattr(request, "remote", "") or "").strip()
        if not remote:
            return web.json_response({"ok": False, "error": "client address unavailable"}, status=503)
        ip_key = hashlib.sha256(remote.encode("utf-8")).hexdigest()
        lockouts = settings.data.get("guest_ip_lockouts")
        lockouts = lockouts if isinstance(lockouts, dict) else {}
        lockouts = {
            key: record for key, record in lockouts.items()
            if isinstance(record, dict) and (
                _guest_lockout_timestamp(record, "locked_until") > now
                or now - _guest_lockout_timestamp(record, "first_failure_at") < 1800
            )
        }
        settings.data["guest_ip_lockouts"] = lockouts
        if ip_key not in lockouts and len(lockouts) >= 2048:
            return web.json_response({"ok": False, "error": "guest access is temporarily unavailable"}, status=503)
        ip_record = lockouts.get(ip_key)
        if isinstance(ip_record, dict) and _guest_lockout_timestamp(ip_record, "locked_until") > now:
            return web.json_response({"ok": False, "error": "guest access temporarily locked for this network"}, status=429)
        if isinstance(ip_record, dict) and now - _guest_lockout_timestamp(ip_record, "first_failure_at") >= 1800:
            lockouts.pop(ip_key, None)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        secret = str(payload.get("secret") or "") if isinstance(payload, dict) else ""
        user_key = str(payload.get("user_hash") or "") if isinstance(payload, dict) else ""
        device_secret = payload.get("device_id") if isinstance(payload, dict) else ""
        device_metadata = payload.get("device_metadata") if isinstance(payload, dict) else None
        if not secret or len(secret) > 128 or len(user_key) > 128:
            if not await _record_guest_link_failure(settings, ip_key, now):
                return web.json_response({"ok": False, "error": "guest access is temporarily unavailable"}, status=503)
            return web.json_response({"ok": False, "error": "invalid guest link"}, status=401)
        match = None
        for user_id, value in settings.data["guest_users"].items():
            if not isinstance(value, dict) or not value.get("enabled"):
                continue
            stored_user_hash = str(value.get("user_hash") or "")
            valid_user = (
                verify_guest_secret(user_key, stored_user_hash)
                if stored_user_hash and user_key
                else not stored_user_hash and not user_key
            )
            if valid_user and verify_guest_secret(secret, str(value.get("secret_hash") or "")):
                match = (user_id, value)
                break
        if not match:
            if not await _record_guest_link_failure(settings, ip_key, now):
                return web.json_response({"ok": False, "error": "guest access is temporarily unavailable"}, status=503)
            return web.json_response({"ok": False, "error": "invalid guest link"}, status=401)
        if ip_key in lockouts:
            lockouts.pop(ip_key, None)
            await _save_guest_settings(settings)
        user_id, guest = match
        configured = settings.data["guest_actions"]
        grants = normalize_guest_grants(guest.get("actions"))
        grants = {item for item in grants if item in configured and sanitize_guest_action_config(configured.get(item))}
        if not grants:
            return web.json_response({"ok": False, "error": "no controls are enabled for this link"}, status=403)
        profile = root.get("users_store").get(user_id, {}) if root.get("users_store") else {}
        profile = profile if isinstance(profile, dict) else {}
        access_window = _guest_access_window(profile, root)
        if not access_window["active"] and not access_window["next_access_at"]:
            return web.json_response({"ok": False, "error": "user access is not currently available"}, status=403)
        registration = _register_guest_device(guest, device_secret, device_metadata, dt_util.now())
        if registration["status"] == "invalid":
            return web.json_response({"ok": False, "error": "browser storage is required for device registration"}, status=400)
        if registration["status"] == "limit":
            return web.json_response({"ok": False, "error": "guest link is at its three-device limit", "device_status": "limit"}, status=403)
        device_record = registration["record"]
        device_for_log = {"id": registration["id"], **device_record}
        if registration["status"] != "approved":
            await _save_guest_settings(settings)
            await _record_guest_page_view(
                hass, root, settings, grants, user_id,
                str(profile.get("name") or user_id), early=not access_window["active"],
                device=device_for_log,
            )
            return web.json_response({
                "ok": False,
                "error": "This browser is waiting for an administrator to approve it.",
                "device_status": "pending",
            }, status=202)
        if registration.get("created") or registration.get("upgraded"):
            await _save_guest_settings(settings)
        raw_session = new_guest_secret()
        session_hash = hash_guest_secret(raw_session)
        sessions = _guest_session_store(root)
        sessions = {
            key: value for key, value in sessions.items()
            if isinstance(value, dict) and value.get("expires_at", 0) > time.time()
        }
        if len(sessions) >= 512:
            return web.json_response({"ok": False, "error": "too many active sessions"}, status=503)
        sessions[session_hash] = {
            "user_id": user_id,
            "device_id": registration["id"],
            "expires_at": now + _guest_session_ttl(access_window, now),
            "actions": sorted(grants),
            "last_actions": [],
        }
        root["guest_sessions"] = sessions
        user_name = str(profile.get("name") or user_id)
        await _record_guest_page_view(
            hass, root, settings, grants, user_id, user_name, early=not access_window["active"],
            device=device_for_log,
        )
        response = web.json_response(_guest_action_response(
            grants, hass=hass, settings=settings,
            user_name=user_name,
            access_window=access_window,
        ))
        response.set_cookie(
            "akuvox_guest_session",
            raw_session,
            max_age=_guest_session_ttl(access_window, now),
            httponly=True,
            secure=True,
            samesite="Strict",
            path="/api/akuvox_ac/guest",
        )
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response


class AkuvoxGuestAction(HomeAssistantView):
    """Execute only an explicitly granted and admin-configured guest action."""

    url = "/api/akuvox_ac/guest/action"
    name = "api:akuvox_ac:guest_action"
    requires_auth = False

    async def post(self, request: web.Request):
        if not request.secure or request.content_type != "application/json":
            return web.json_response({"ok": False, "error": "secure JSON request required"}, status=403)
        content_length = getattr(request, "content_length", None)
        if content_length is not None and content_length > 4096:
            return web.json_response({"ok": False, "error": "guest action request is too large"}, status=413)
        origin = request.headers.get("Origin", "")
        expected_origin = f"{request.scheme}://{request.host}"
        if origin != expected_origin:
            return web.json_response({"ok": False, "error": "request origin rejected"}, status=403)
        hass: HomeAssistant = request.app["hass"]
        root = hass.data.get(DOMAIN, {}) or {}
        settings = _guest_settings(root)
        raw_session = request.cookies.get("akuvox_guest_session", "")
        session = _guest_session_store(root).get(hash_guest_secret(raw_session)) if raw_session else None
        if not settings or not isinstance(session, dict) or session.get("expires_at", 0) <= time.time():
            return web.json_response({"ok": False, "error": "guest session expired"}, status=401)
        previous = [stamp for stamp in session.get("last_actions", []) if time.time() - stamp < 60]
        if len(previous) >= 10:
            return web.json_response({"ok": False, "error": "too many requests"}, status=429)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        action = str(payload.get("action") or "") if isinstance(payload, dict) else ""
        allowed = normalize_guest_grants(session.get("actions"))
        current_guest = settings.data["guest_users"].get(str(session.get("user_id") or ""), {})
        allowed &= normalize_guest_grants(current_guest.get("actions")) if isinstance(current_guest, dict) and current_guest.get("enabled") else set()
        device_id = str(session.get("device_id") or "")
        device_record = current_guest.get("devices", {}).get(device_id) if isinstance(current_guest, dict) and isinstance(current_guest.get("devices"), dict) else None
        if not isinstance(device_record, dict) or device_record.get("approved") is not True:
            return web.json_response({"ok": False, "error": "device approval required"}, status=401)
        config = sanitize_guest_action_config(settings.data["guest_actions"].get(action))
        if action not in allowed or not config:
            return web.json_response({"ok": False, "error": "action is not permitted"}, status=403)
        user_id = str(session.get("user_id") or "")
        profile = root.get("users_store").get(user_id, {}) if root.get("users_store") else {}
        if not _guest_access_window(profile, root)["active"]:
            return web.json_response({"ok": False, "error": "user access is not currently active"}, status=403)
        user_name = str(profile.get("name") or user_id)
        try:
            await _execute_configured_guest_action(
                hass, root, config=config, user_id=user_id,
                user_name=user_name, context=request.get("context"),
                event_metadata=_guest_audit_metadata(
                    {"id": device_id, **device_record},
                    _guest_location_event_fields(payload.get("location"), settings),
                ),
            )
        except Exception as err:
            _LOGGER.debug("Guest action failed (%s): %s", action, err)
            return web.json_response({"ok": False, "error": "action could not be completed"}, status=502)
        previous.append(time.time())
        session["last_actions"] = previous
        response = {"ok": True}
        lights_state = _guest_external_lights_state(hass, settings, allowed)
        if lights_state is not None:
            response["external_lights_state"] = lights_state
        if allowed.intersection({"gate_open", "gate_close", "gate_hold_open", "pedestrian_open"}):
            response["gate_state"] = _guest_gate_state(hass, settings)
            response["gate_safety_blocked"] = _guest_gate_safety_blocked(hass, settings)
            response["gate_hold_open_active"] = (
                "gate_hold_open" in allowed and _guest_gate_hold_open_active(hass, settings)
            )
        response["custom_toggle_states"] = _guest_custom_toggle_states(hass, settings, allowed)
        return web.json_response(response)


class AkuvoxHikvisionANPR(HomeAssistantView):
    """Receive Hikvision ISAPI HTTP-host ANPR notifications (XML or JSON)."""

    url = "/api/akuvox_ac/anpr/{camera_id}"
    name = "api:akuvox_ac:hikvision_anpr"
    requires_auth = False

    async def post(self, request: web.Request, camera_id: str):
        hass: HomeAssistant = request.app["hass"]
        root = hass.data.get(DOMAIN, {}) or {}
        settings = _guest_settings(root)
        camera = settings.data["anpr_cameras"].get(camera_id) if settings else None
        if not isinstance(camera, dict) or not camera.get("enabled"):
            return web.json_response({"ok": False}, status=404)
        authorization = request.headers.get("Authorization", "")
        remote_ip = str(camera.get("remote_ip") or "").strip()
        if not request.secure and not remote_ip:
            return web.json_response({"ok": False, "error": "HTTP camera requests require a source IP allowlist"}, status=403)
        if remote_ip and request.remote != remote_ip:
            return web.json_response({"ok": False}, status=403)
        digest_fields = hikvision_digest_fields(authorization)
        nonce = digest_fields.get("nonce", "")
        nonce_state = root.get("anpr_nonces", {}).get(nonce) if nonce else None
        nonce_count = hikvision_digest_nonce_count(authorization)
        try:
            uri = request.rel_url.raw_path
        except Exception:
            uri = request.path
        authenticated = bool(
            isinstance(nonce_state, dict)
            and nonce_state.get("camera_id") == camera_id
            and nonce_state.get("remote_ip") == str(request.remote or "")
            and nonce_state.get("expires_at", 0) > time.time()
            and nonce_count is not None
            and nonce_count > nonce_state.get("nonce_count", 0)
            and verify_hikvision_digest(
                authorization,
                method=str(request.method),
                uri=uri,
                username=str(camera.get("username") or ""),
                realm=str(camera.get("realm") or "Akuvox ANPR"),
                ha1=str(camera.get("digest_ha1") or ""),
                nonce=nonce,
            )
        )
        if not authenticated:
            return _hikvision_digest_challenge(root, camera_id, str(request.remote or ""))
        nonce_state["nonce_count"] = nonce_count
        try:
            if request.content_length is not None and request.content_length > MAX_HIKVISION_BODY:
                return web.json_response({"ok": False}, status=413)
            body = await request.content.read(MAX_HIKVISION_BODY + 1)
        except Exception:
            return web.json_response({"ok": False}, status=400)
        if len(body) > MAX_HIKVISION_BODY:
            return web.json_response({"ok": False}, status=413)
        parsed = parse_hikvision_notification(body)
        if not parsed:
            return web.json_response({"ok": False}, status=400)
        camera["last_seen"] = dt_util.now().isoformat()
        last_saved = root.setdefault("anpr_last_seen_saved", {})
        if not isinstance(last_saved, dict):
            last_saved = {}
            root["anpr_last_seen_saved"] = last_saved
        if time.time() - float(last_saved.get(camera_id) or 0) >= 60:
            try:
                await _save_guest_settings(settings)
                last_saved[camera_id] = time.time()
            except Exception as err:
                _LOGGER.debug("Unable to persist Hikvision last-seen time: %s", err)
        digest = hashlib.sha256(body).hexdigest()
        seen = root.setdefault("anpr_seen_events", {})
        seen = {key: stamp for key, stamp in seen.items() if time.time() - stamp < 30}
        if digest in seen:
            return web.json_response({"ok": True, "duplicate": True})
        users_store = root.get("users_store")
        direction = resolve_anpr_event_direction(parsed, camera)
        plate_match = None
        if users_store:
            for user_id, profile in (users_store.all() or {}).items():
                if not isinstance(profile, dict):
                    continue
                if parsed["license_plate"] in {
                    normalize_license_plate(item)
                    for item in _extract_license_plates(profile)
                }:
                    plate_match = (str(user_id), profile)
                    break
        user_id, profile = plate_match if plate_match else ("", {})
        user_name = str(profile.get("name") or user_id) if profile else ""
        assigned = bool(plate_match)
        active_user = str(profile.get("status") or "active").strip().lower() == "active" if assigned else False
        authorized = bool(
            assigned and active_user and direction == "arrived"
            and _anpr_user_is_allowed_for_device(
                profile, root, str(camera.get("entry_id") or ""), settings
            )
        )
        event_result = "unassigned" if not assigned else ("authorized" if authorized else ("observed" if direction == "left" else "unauthorized"))
        history_store = root.get("anpr_history_store")
        if history_store and hasattr(history_store, "async_add_event"):
            try:
                await history_store.async_add_event({
                    "plate": parsed["license_plate"],
                    "timestamp": parsed.get("timestamp") or dt_util.now().isoformat(),
                    "direction": direction,
                    "camera_id": camera_id,
                    "camera_name": str(camera.get("display_name") or camera_id),
                    "result": event_result,
                    "user_id": user_id,
                    "user_name": user_name,
                }, digest)
            except Exception:
                _LOGGER.error("Unable to persist ANPR detection history")
                return web.json_response({"ok": False, "error": "ANPR history unavailable"}, status=503)
        else:
            _LOGGER.error("ANPR history store is unavailable; detection was not processed")
            return web.json_response({"ok": False, "error": "ANPR history unavailable"}, status=503)
        if not assigned:
            seen[digest] = time.time()
            root["anpr_seen_events"] = seen
            return web.json_response({"ok": True, "matched": False, "direction": direction})
        try:
            if direction == "left":
                if active_user:
                    await _record_anpr_departure(
                        hass, root, entry_id=str(camera.get("entry_id") or ""),
                        user_id=user_id, user_name=user_name,
                        camera_name=str(camera.get("display_name") or camera_id),
                    )
                result = {"ok": True, "entry_id": camera.get("entry_id")}
            elif not authorized:
                seen[digest] = time.time()
                root["anpr_seen_events"] = seen
                return web.json_response({"ok": True, "matched": True, "direction": direction, "access_granted": False})
            else:
                result = await async_open_gate(
                    hass, root, entry_id=camera.get("entry_id"),
                    triggered_by_id=user_id, triggered_by_name=user_name,
                    event_label=f"{user_name} arrived (ANPR)",
                )
        except Exception as err:
            _LOGGER.debug("Hikvision ANPR action failed: %s", err)
            return web.json_response({"ok": False, "error": "Akuvox relay unavailable"}, status=502)
        seen[digest] = time.time()
        root["anpr_seen_events"] = seen
        return web.json_response({
            "ok": True, "matched": True, "direction": direction,
            "access_granted": authorized,
            "entry_id": result.get("entry_id"),
        })


class AkuvoxANPRHistoryVehicles(HomeAssistantView):
    """Admin-only registration search over persisted ANPR detections."""

    url = "/api/akuvox_ac/anpr-history/vehicles"
    name = "api:akuvox_ac:anpr_history_vehicles"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_manage_dashboard_access(request, hass):
            return _dashboard_access_denied_response()
        root = hass.data.get(DOMAIN, {}) or {}
        store = root.get("anpr_history_store")
        query = str(request.query.get("q", ""))[:24]
        return web.json_response({"vehicles": build_vehicle_summary(store.events() if store else [], query)})


class AkuvoxANPRHistoryEvents(HomeAssistantView):
    """Admin-only complete event history for one normalized registration."""

    url = "/api/akuvox_ac/anpr-history/events"
    name = "api:akuvox_ac:anpr_history_events"
    requires_auth = False

    async def get(self, request: web.Request):
        hass: HomeAssistant = request.app["hass"]
        if not _request_can_manage_dashboard_access(request, hass):
            return _dashboard_access_denied_response()
        plate = normalize_license_plate(str(request.query.get("plate", "")))
        if not 2 <= len(plate) <= 12:
            return web.json_response({"error": "A valid registration is required"}, status=400)
        root = hass.data.get(DOMAIN, {}) or {}
        store = root.get("anpr_history_store")
        events = [event for event in store.events() if normalize_license_plate(event.get("plate")) == plate] if store else []
        events.sort(key=lambda event: str(event.get("timestamp") or ""), reverse=True)
        return web.json_response({"plate": plate, "events": events})


# ========================= REGISTER =========================
def register_ui(hass: HomeAssistant) -> None:
    hass.http.register_view(AkuvoxStaticAssets())
    hass.http.register_view(AkuvoxDashboardView())
    hass.http.register_view(AkuvoxUIView())
    hass.http.register_view(AkuvoxUISession())
    hass.http.register_view(AkuvoxUIImpersonation())
    hass.http.register_view(AkuvoxUIAction())
    hass.http.register_view(AkuvoxUIDevices())
    hass.http.register_view(AkuvoxUISettings())
    hass.http.register_view(AkuvoxUIPhones())
    hass.http.register_view(AkuvoxUIDiagnostics())
    hass.http.register_view(AkuvoxUISupportBundle())
    hass.http.register_view(AkuvoxUIReserveId())
    hass.http.register_view(AkuvoxUIReleaseId())   # <-- new
    hass.http.register_view(AkuvoxUIReservationPing())
    hass.http.register_view(AkuvoxUIUploadFace())
    hass.http.register_view(AkuvoxInboundCallWebhook())
    hass.http.register_view(AkuvoxUIRemoteEnrol())
    hass.http.register_view(AkuvoxGuestPage())
    hass.http.register_view(AkuvoxGuestAdmin())
    hass.http.register_view(AkuvoxGuestSession())
    hass.http.register_view(AkuvoxGuestAction())
    hass.http.register_view(AkuvoxHikvisionANPR())
    hass.http.register_view(AkuvoxANPRHistoryVehicles())
    hass.http.register_view(AkuvoxANPRHistoryEvents())
