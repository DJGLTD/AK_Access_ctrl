import json

import pytest

from custom_components.akuvox_ac.guest_access import (
    ALLOWED_GUEST_ACTIONS,
    hash_guest_secret,
    normalize_guest_grants,
    parse_hikvision_notification,
)


def test_guest_secret_is_only_stored_as_sha256_digest():
    secret = "A" * 64
    assert hash_guest_secret(secret) != secret
    assert len(hash_guest_secret(secret)) == 64


def test_guest_grants_are_restricted_to_known_actions():
    assert normalize_guest_grants(["gate_open", "external_lights_on", "unknown"]) == {
        "gate_open",
        "external_lights_on",
    }
    assert normalize_guest_grants("gate_open") == set()
    assert ALLOWED_GUEST_ACTIONS


def test_parse_hikvision_isapi_anpr_xml_notification():
    payload = b'''<EventNotificationAlert><eventType>ANPR</eventType><eventState>active</eventState><ANPR><licensePlate> ab12 cde </licensePlate></ANPR></EventNotificationAlert>'''
    assert parse_hikvision_notification(payload) == {
        "event_type": "anpr",
        "event_state": "active",
        "license_plate": "AB12CDE",
    }


def test_parse_hikvision_json_notification_and_reject_non_anpr():
    payload = json.dumps({"eventType": "ANPR", "eventState": "active", "ANPR": {"licensePlate": "xy34 zzz"}}).encode()
    parsed = parse_hikvision_notification(payload)
    assert parsed["license_plate"] == "XY34ZZZ"
    assert parse_hikvision_notification(b'{"eventType":"VMD","licensePlate":"XY34ZZZ"}') is None


def test_parse_hikvision_rejects_oversized_or_malformed_payload():
    assert parse_hikvision_notification(b"<x>") is None
    assert parse_hikvision_notification(b"x" * 1_048_577) is None
