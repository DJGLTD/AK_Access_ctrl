"""Helpers for scoped guest controls and Hikvision ANPR notifications."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import re
import secrets
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, Optional, Set

ALLOWED_GUEST_ACTIONS = frozenset(
    {
        "gate_open",
        "gate_hold_open",
        "pedestrian_open",
        "gate_close",
        "external_lights_on",
        "external_lights_off",
    }
)

GUEST_ACTION_LABELS = {
    "gate_open": "opened the gate",
    "gate_hold_open": "held the gate open",
    "pedestrian_open": "opened the pedestrian gate",
    "gate_close": "closed the gate",
    "external_lights_on": "turned the external lights on",
    "external_lights_off": "turned the external lights off",
}

MAX_HIKVISION_BODY = 5_242_880
_PLATE_RE = re.compile(r"[^A-Z0-9]")
_CUSTOM_TOGGLE_ACTION_RE = re.compile(r"custom_([a-z0-9_]{1,32})_(on|off)\Z")


def custom_toggle_action_parts(action: Any) -> Optional[tuple[str, str]]:
    """Return the custom toggle id and direction for a strictly-shaped action id."""
    match = _CUSTOM_TOGGLE_ACTION_RE.fullmatch(str(action or "").strip())
    return (match.group(1), match.group(2)) if match else None


def new_guest_secret() -> str:
    """Return a high-entropy bearer secret for a user-scoped guest link."""
    return secrets.token_urlsafe(32)


def hash_guest_secret(secret: str) -> str:
    """Hash guest bearer secrets before they are persisted."""
    return hashlib.sha256(str(secret).encode("utf-8")).hexdigest()


def verify_guest_secret(secret: str, expected_hash: str) -> bool:
    """Compare a submitted secret without leaking timing information."""
    if not secret or not expected_hash:
        return False
    return hmac.compare_digest(hash_guest_secret(secret), str(expected_hash))


def _md5_hex(value: str) -> str:
    return hashlib.md5(value.encode("utf-8"), usedforsecurity=False).hexdigest()


def hikvision_digest_ha1(username: str, realm: str, password: str) -> str:
    """Precompute the HA1 value used by Hikvision's documented MD5 digest mode."""
    return _md5_hex(f"{username}:{realm}:{password}")


def hikvision_digest_fields(authorization: str) -> Dict[str, str]:
    """Parse the conservative, quoted/unquoted fields used by camera Digest auth."""
    if not authorization.lower().startswith("digest "):
        return {}
    return {
        key.lower(): value.strip().strip('"')
        for key, value in re.findall(
            r'([A-Za-z]+)\s*=\s*("[^"\r\n]*"|[^,\s]+)', authorization[7:]
        )
    }


def verify_hikvision_digest(
    authorization: str,
    *,
    method: str,
    uri: str,
    username: str,
    realm: str,
    ha1: str,
    nonce: str,
) -> bool:
    """Validate an RFC 2617 MD5/qop=auth request from an HTTP-host camera."""
    if not authorization.lower().startswith("digest "):
        return False
    fields = hikvision_digest_fields(authorization)
    if (
        fields.get("username") != username
        or fields.get("realm") != realm
        or fields.get("nonce") != nonce
        or fields.get("uri") != uri
        or fields.get("qop", "auth").lower() != "auth"
        or fields.get("algorithm", "MD5").upper() not in {"MD5", "MD5-SESS"}
    ):
        return False
    ha2 = _md5_hex(f"{method}:{uri}")
    qop = fields.get("qop", "auth")
    if fields.get("algorithm", "MD5").upper() == "MD5-SESS":
        cnonce = fields.get("cnonce", "")
        if not cnonce:
            return False
        ha1 = _md5_hex(f"{ha1}:{nonce}:{cnonce}")
    if qop:
        expected = _md5_hex(
            f"{ha1}:{nonce}:{fields.get('nc', '')}:{fields.get('cnonce', '')}:{qop}:{ha2}"
        )
    else:
        expected = _md5_hex(f"{ha1}:{nonce}:{ha2}")
    return hmac.compare_digest(expected, fields.get("response", ""))


def hikvision_digest_nonce_count(authorization: str) -> Optional[int]:
    """Read the monotonic Digest nonce count used to reject request replays."""
    if not authorization.lower().startswith("digest "):
        return None
    fields = hikvision_digest_fields(authorization)
    count = fields.get("nc", "")
    if not re.fullmatch(r"[0-9a-fA-F]{8}", count):
        return None
    return int(count, 16)


def normalize_guest_grants(actions: Any) -> Set[str]:
    """Keep supported grants and make each on/off toggle pair inseparable."""
    if not isinstance(actions, (list, tuple, set, frozenset)):
        return set()
    grants = set()
    for item in actions:
        action = str(item).strip()
        parts = custom_toggle_action_parts(action)
        if action in ALLOWED_GUEST_ACTIONS or parts:
            grants.add(action)
        if action in {"external_lights_on", "external_lights_off"}:
            grants.add("external_lights_off" if action.endswith("_on") else "external_lights_on")
        elif parts:
            toggle_id, direction = parts
            grants.add(f"custom_{toggle_id}_{'off' if direction == 'on' else 'on'}")
    return grants


def normalize_license_plate(value: Any) -> str:
    """Normalize plate text for matching across camera formatting variants."""
    return _PLATE_RE.sub("", str(value or "").upper())


def sanitize_guest_action_config(value: Any) -> Optional[Dict[str, str]]:
    """Validate a configured HA service target against a narrow allowlist."""
    if not isinstance(value, dict):
        return None
    action = str(value.get("action") or "").strip()
    custom_parts = custom_toggle_action_parts(action)
    if action not in ALLOWED_GUEST_ACTIONS and not custom_parts:
        return None
    state_entity = str(value.get("state_entity") or "").strip().lower()
    active_state = str(value.get("active_state") or "on").strip().lower()
    if state_entity and not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", state_entity):
        return None
    state_config = {"state_entity": state_entity, "active_state": active_state} if state_entity else {}
    if state_entity and (not active_state or len(active_state) > 32 or not re.fullmatch(r"[a-z0-9_ -]+", active_state)):
        return None
    mode = str(value.get("mode") or "service").strip().lower()
    if mode == "akuvox" and action in {"gate_open", "pedestrian_open"}:
        entry_id = str(value.get("entry_id") or "").strip()
        relay = str(value.get("relay") or "").strip()
        if entry_id and relay in {"1", "2"}:
            return {"action": action, "mode": mode, "entry_id": entry_id, "relay": relay, **state_config}
        return None
    if mode != "service":
        return None
    service = str(value.get("service") or "").strip().lower()
    entity_id = str(value.get("entity_id") or "").strip().lower()
    domain, separator, service_name = service.partition(".")
    if not separator or not re.fullmatch(r"[a-z_]+", domain) or not re.fullmatch(r"[a-z_]+", service_name):
        return None
    if not re.fullmatch(r"[a-z_]+\.[a-z0-9_]+", entity_id):
        return None
    entry_id = str(value.get("entry_id") or "").strip()
    if not entry_id:
        return None
    if custom_parts:
        toggle_id, direction = custom_parts
        label = re.sub(r"\s+", " ", str(value.get("label") or "").strip())
        expected_service = f"{entity_id.split('.', 1)[0]}.turn_{direction}"
        if (
            len(label) < 1 or len(label) > 48
            or entity_id.split('.', 1)[0] not in {"light", "switch"}
            or service != expected_service
        ):
            return None
        return {
            "action": action, "mode": mode, "service": service,
            "entity_id": entity_id, "entry_id": entry_id,
            "label": label, "toggle_id": toggle_id,
        }
    allowed = {
        "gate_open": {"switch.turn_on", "cover.open_cover", "automation.trigger", "script.turn_on"},
        "gate_hold_open": {"switch.turn_on", "automation.trigger", "script.turn_on"},
        "pedestrian_open": {"switch.turn_on", "cover.open_cover", "automation.trigger", "script.turn_on"},
        "gate_close": {"switch.turn_off", "cover.close_cover", "automation.trigger", "script.turn_on"},
        "external_lights_on": {"light.turn_on", "switch.turn_on", "automation.trigger", "script.turn_on"},
        "external_lights_off": {"light.turn_off", "switch.turn_off", "automation.trigger", "script.turn_on"},
    }
    if service not in allowed[action] or domain not in {"switch", "cover", "automation", "script", "light"}:
        return None
    if domain != "automation" and entity_id.split(".", 1)[0] != domain:
        return None
    return {"action": action, "mode": mode, "service": service, "entity_id": entity_id, "entry_id": entry_id, **state_config}


def _flatten_json(value: Any) -> Iterable[tuple[str, Any]]:
    if isinstance(value, dict):
        for key, item in value.items():
            yield str(key).lower(), item
            yield from _flatten_json(item)
    elif isinstance(value, list):
        for item in value:
            yield from _flatten_json(item)


def parse_hikvision_notification(body: bytes) -> Optional[Dict[str, str]]:
    """Parse common Hikvision ISAPI XML/JSON HTTP-host ANPR event payloads."""
    if not isinstance(body, bytes) or not body or len(body) > MAX_HIKVISION_BODY:
        return None
    fields: list[tuple[str, str]] = []
    try:
        text = body.decode("utf-8-sig")
        payload = json.loads(text)
        if not isinstance(payload, (dict, list)):
            return None
        fields = [(key, str(value)) for key, value in _flatten_json(payload) if not isinstance(value, (dict, list))]
    except (UnicodeDecodeError, json.JSONDecodeError):
        try:
            if b"<!DOCTYPE" in body.upper() or b"<!ENTITY" in body.upper():
                return None
            match = re.search(
                rb"(<(?:[\w.-]+:)?EventNotificationAlert\b[\s\S]*?</(?:[\w.-]+:)?EventNotificationAlert\s*>)",
                body,
            )
            if not match:
                return None
            root = ET.fromstring(match.group(1))
        except (ET.ParseError, ValueError):
            return None
        fields = [
            (node.tag.rsplit("}", 1)[-1].lower(), (node.text or "").strip())
            for node in root.iter()
            if node.text and node.text.strip()
        ]
    values: Dict[str, list[str]] = {}
    for key, value in fields:
        values.setdefault(key.lower(), []).append(value.strip())
    event_types = values.get("eventtype", []) + values.get("event_type", [])
    if not any("anpr" in event_type.lower() for event_type in event_types):
        return None
    states = values.get("eventstate", []) + values.get("event_state", [])
    if states and not any(state.lower() in {"active", "start", "occurred"} for state in states):
        return None
    plates = (
        values.get("licenseplate", [])
        + values.get("license_plate", [])
        + values.get("platenumber", [])
        + values.get("plate_number", [])
        + values.get("plateno", [])
    )
    plate = next((normalize_license_plate(item) for item in plates if item.strip()), "")
    if not 2 <= len(plate) <= 12:
        return None
    vehicle_heads = values.get("vehiclehead", []) + values.get("vehicle_head", [])
    plate_modes = values.get("picrecogmode", []) + values.get("pic_recog_mode", [])
    plate_face = ""
    if any(value.strip().lower() in {"forward", "front"} for value in vehicle_heads) or any(
        value.strip() == "0" for value in plate_modes
    ):
        plate_face = "front"
    elif any(value.strip().lower() in {"back", "backward", "rear"} for value in vehicle_heads) or any(
        value.strip() == "1" for value in plate_modes
    ):
        plate_face = "rear"
    entrance_directions = (
        values.get("entrancedirection", [])
        + values.get("entrance_direction", [])
        + values.get("direction", [])
    )
    entrance_direction = next(
        (value.strip().lower() for value in entrance_directions if value.strip().lower() in {"enter", "leave"}),
        "",
    )
    event_times = values.get("datetime", []) + values.get("eventtime", []) + values.get("event_time", [])
    return {
        "event_type": "anpr",
        "event_state": (states[0].lower() if states else "active"),
        "license_plate": plate,
        "plate_face": plate_face,
        "entrance_direction": entrance_direction,
        "timestamp": next((value[:64] for value in event_times if value.strip()), ""),
    }


def resolve_anpr_event_direction(parsed: Any, camera: Any) -> str:
    """Classify Hikvision entry/exit metadata using the configured plate-side map."""
    if not isinstance(parsed, dict):
        return "arrived"
    entrance_direction = str(parsed.get("entrance_direction") or "").strip().lower()
    if entrance_direction == "enter":
        return "arrived"
    if entrance_direction == "leave":
        return "left"
    plate_face = str(parsed.get("plate_face") or "").strip().lower()
    if plate_face not in {"front", "rear"}:
        # Preserve existing cameras that don't include direction metadata.
        return "arrived"
    front_is_arrival = not isinstance(camera, dict) or camera.get("front_is_arrival", True) is not False
    is_arrival = (plate_face == "front") == front_is_arrival
    return "arrived" if is_arrival else "left"


def normalize_ip_address(value: Any) -> str:
    """Validate an optional camera source IP address."""
    text = str(value or "").strip()
    if not text:
        return ""
    return str(ipaddress.ip_address(text))


def access_schedule_is_active(profile: Any, schedules: Any, now: datetime) -> bool:
    """Evaluate the assigned local access schedule without opening device access broadly."""
    if not isinstance(profile, dict):
        return False
    schedule_id = str(profile.get("schedule_id") or "").strip()
    name = str(profile.get("schedule_name") or "24/7 Access").strip()
    lowered = name.lower()
    if schedule_id == "1002" or lowered == "no access":
        return False
    if lowered in {"24/7 access", "24/7", "24x7", "always"}:
        return True
    if not isinstance(schedules, dict):
        return False
    spec = schedules.get(name)
    if not isinstance(spec, dict):
        return False
    today = now.date()
    start_date = _parse_schedule_date(spec.get("date_start"))
    end_date = _parse_schedule_date(spec.get("date_end"))
    if start_date and today < start_date:
        return False
    if end_date and today > end_date:
        return False
    days = {str(day).strip().lower()[:3] for day in (spec.get("days") or [])}
    current_day = now.strftime("%a").lower()
    previous_day = (now.date().toordinal() - 1)
    previous_day_key = date.fromordinal(previous_day).strftime("%a").lower()
    start_minute = _parse_schedule_minute(spec.get("start"))
    end_minute = _parse_schedule_minute(spec.get("end"))
    if start_minute is None or end_minute is None:
        return False
    current_minute = now.hour * 60 + now.minute
    if start_minute <= end_minute:
        return current_day in days and start_minute <= current_minute <= end_minute
    return (current_day in days and current_minute >= start_minute) or (
        previous_day_key in days and current_minute <= end_minute
    )


def next_access_schedule_start(profile: Any, schedules: Any, now: datetime) -> Optional[datetime]:
    """Return the next start of an access window, including delayed user starts."""
    if not isinstance(profile, dict):
        return None
    schedule_id = str(profile.get("schedule_id") or "").strip()
    name = str(profile.get("schedule_name") or "24/7 Access").strip()
    lowered = name.lower()
    if schedule_id == "1002" or lowered == "no access":
        return None

    profile_start = _parse_schedule_date(profile.get("access_start"))
    profile_end = _parse_schedule_date(profile.get("access_end"))
    if profile_end and profile_end < now.date():
        return None

    if lowered in {"24/7 access", "24/7", "24x7", "always"}:
        if profile_start and profile_start > now.date():
            return datetime.combine(profile_start, datetime.min.time(), tzinfo=now.tzinfo)
        return None

    spec = schedules.get(name) if isinstance(schedules, dict) else None
    if not isinstance(spec, dict):
        return None
    schedule_start = _parse_schedule_date(spec.get("date_start"))
    schedule_end = _parse_schedule_date(spec.get("date_end"))
    earliest = max(filter(None, (now.date(), profile_start, schedule_start)))
    latest = min(filter(None, (profile_end, schedule_end)), default=None)
    if latest and earliest > latest:
        return None
    days = {str(day).strip().lower()[:3] for day in (spec.get("days") or [])}
    start_minute = _parse_schedule_minute(spec.get("start"))
    if not days or start_minute is None:
        return None

    for offset in range(8):
        candidate_date = earliest + timedelta(days=offset)
        if latest and candidate_date > latest:
            return None
        if candidate_date.strftime("%a").lower() not in days:
            continue
        candidate = datetime.combine(candidate_date, datetime.min.time(), tzinfo=now.tzinfo) + timedelta(minutes=start_minute)
        if candidate >= now:
            return candidate
    return None


def _parse_schedule_date(value: Any) -> Optional[date]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _parse_schedule_minute(value: Any) -> Optional[int]:
    text = str(value or "").strip()
    match = re.fullmatch(r"(\d{1,2}):(\d{2})", text)
    if not match:
        return None
    hour, minute = int(match.group(1)), int(match.group(2))
    if hour > 23 or minute > 59:
        return None
    return hour * 60 + minute
