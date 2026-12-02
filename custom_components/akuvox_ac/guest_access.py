"""Helpers for scoped guest controls and Hikvision ANPR notifications."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import xml.etree.ElementTree as ET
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

MAX_HIKVISION_BODY = 1_048_576
_PLATE_RE = re.compile(r"[^A-Z0-9]")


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


def normalize_guest_grants(actions: Any) -> Set[str]:
    """Keep only explicit, supported action grants."""
    if not isinstance(actions, (list, tuple, set, frozenset)):
        return set()
    return {str(action).strip() for action in actions if str(action).strip() in ALLOWED_GUEST_ACTIONS}


def sanitize_guest_action_config(value: Any) -> Optional[Dict[str, str]]:
    """Validate a configured HA service target against a narrow allowlist."""
    if not isinstance(value, dict):
        return None
    action = str(value.get("action") or "").strip()
    if action not in ALLOWED_GUEST_ACTIONS:
        return None
    mode = str(value.get("mode") or "service").strip().lower()
    if mode == "akuvox" and action in {"gate_open", "pedestrian_open"}:
        entry_id = str(value.get("entry_id") or "").strip()
        relay = str(value.get("relay") or "").strip()
        if entry_id and relay in {"1", "2"}:
            return {"action": action, "mode": mode, "entry_id": entry_id, "relay": relay}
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
    return {"action": action, "mode": mode, "service": service, "entity_id": entity_id}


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
        payload = json.loads(body.decode("utf-8-sig"))
        if not isinstance(payload, (dict, list)):
            return None
        fields = [(key, str(value)) for key, value in _flatten_json(payload) if not isinstance(value, (dict, list))]
    except (UnicodeDecodeError, json.JSONDecodeError):
        try:
            root = ET.fromstring(body)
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
    plates = values.get("licenseplate", []) + values.get("license_plate", [])
    plate = next((_PLATE_RE.sub("", item.upper()) for item in plates if item.strip()), "")
    if not 2 <= len(plate) <= 12:
        return None
    return {
        "event_type": "anpr",
        "event_state": (states[0].lower() if states else "active"),
        "license_plate": plate,
    }
