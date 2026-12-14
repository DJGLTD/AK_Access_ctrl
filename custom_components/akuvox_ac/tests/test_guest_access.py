import json
import hashlib
import re
import pytest
import asyncio
from types import SimpleNamespace
from pathlib import Path


from custom_components.akuvox_ac.guest_access import (
    ALLOWED_GUEST_ACTIONS,
    hash_guest_secret,
    hikvision_digest_ha1,
    hikvision_digest_nonce_count,
    normalize_guest_grants,
    parse_hikvision_notification,
    sanitize_guest_action_config,
    normalize_ip_address,
    verify_guest_secret,
    verify_hikvision_digest,
)
from custom_components.akuvox_ac import http as http_module


def test_guest_secret_is_only_stored_as_sha256_digest():
    secret = "A" * 64
    assert hash_guest_secret(secret) != secret
    assert len(hash_guest_secret(secret)) == 64


def test_guest_grants_are_restricted_to_known_actions():
    assert normalize_guest_grants(["gate_open", "external_lights_on", "unknown"]) == {
        "gate_open",
        "external_lights_on",
        "external_lights_off",
    }
    assert normalize_guest_grants("gate_open") == set()
    assert ALLOWED_GUEST_ACTIONS


def test_custom_guest_toggle_grant_always_includes_both_directions():
    assert normalize_guest_grants(["custom_drive_lights_on"]) == {
        "custom_drive_lights_on",
        "custom_drive_lights_off",
    }
    assert normalize_guest_grants(["custom_drive_lights_off"]) == {
        "custom_drive_lights_on",
        "custom_drive_lights_off",
    }


def test_custom_guest_toggle_configuration_is_limited_to_matching_light_or_switch_service():
    assert sanitize_guest_action_config({
        "action": "custom_drive_lights_on", "mode": "service", "service": "light.turn_on",
        "entity_id": "light.drive", "entry_id": "gate-entry", "label": "Drive lights",
    })["toggle_id"] == "drive_lights"
    assert sanitize_guest_action_config({
        "action": "custom_drive_lights_off", "mode": "service", "service": "light.turn_on",
        "entity_id": "light.drive", "entry_id": "gate-entry", "label": "Drive lights",
    }) is None
    assert sanitize_guest_action_config({
        "action": "custom_drive_lights_on", "mode": "service", "service": "lock.unlock",
        "entity_id": "lock.front_door", "entry_id": "gate-entry", "label": "Door",
    }) is None


def test_parse_hikvision_isapi_anpr_xml_notification():
    payload = b'''<EventNotificationAlert><eventType>ANPR</eventType><eventState>active</eventState><ANPR><licensePlate> ab12 cde </licensePlate></ANPR></EventNotificationAlert>'''
    assert parse_hikvision_notification(payload) == {
        "event_type": "anpr",
        "event_state": "active",
        "license_plate": "AB12CDE",
        "plate_face": "",
        "entrance_direction": "",
        "timestamp": "",
    }


def test_hikvision_direction_mapping_classifies_arrival_and_departure():
    from custom_components.akuvox_ac.guest_access import resolve_anpr_event_direction

    front = parse_hikvision_notification(
        b'<EventNotificationAlert><eventType>ANPR</eventType><ANPR><licensePlate>AB12CDE</licensePlate>'
        b'<pictureInfoList><pictureInfo><vehicleHead>forward</vehicleHead></pictureInfo></pictureInfoList>'
        b'</ANPR></EventNotificationAlert>'
    )
    rear = {**(front or {}), "plate_face": "rear"}
    assert resolve_anpr_event_direction(front or {}, {"front_is_arrival": True}) == "arrived"
    assert resolve_anpr_event_direction(rear, {"front_is_arrival": True}) == "left"
    assert resolve_anpr_event_direction(front or {}, {"front_is_arrival": False}) == "left"
    assert resolve_anpr_event_direction(rear, {"front_is_arrival": False}) == "arrived"
    rear_payload = parse_hikvision_notification(
        b'<EventNotificationAlert><eventType>ANPR</eventType><ANPR><licensePlate>AB12CDE</licensePlate>'
        b'<pictureInfoList><pictureInfo><vehicleHead>back</vehicleHead></pictureInfo></pictureInfoList>'
        b'</ANPR></EventNotificationAlert>'
    )
    assert rear_payload["plate_face"] == "rear"


def test_hikvision_event_timestamp_is_retained():
    parsed = parse_hikvision_notification(
        b'<EventNotificationAlert><eventType>ANPR</eventType><dateTime>2026-12-01T10:15:00+00:00</dateTime>'
        b'<licensePlate>AB12CDE</licensePlate></EventNotificationAlert>'
    )
    assert parsed["timestamp"] == "2026-12-01T10:15:00+00:00"


def test_hikvision_entry_direction_overrides_front_rear_mapping():
    from custom_components.akuvox_ac.guest_access import resolve_anpr_event_direction

    assert resolve_anpr_event_direction(
        {"plate_face": "front", "entrance_direction": "leave"},
        {"front_is_arrival": True},
    ) == "left"


def test_anpr_devices_serialize_for_dashboard_overview():
    last_seen = http_module.dt_util.now().isoformat()
    settings = SimpleNamespace(data={"anpr_cameras": {
        "front-drive": {
            "enabled": True, "display_name": "Front Drive", "manufacturer": "hikvision",
                "entry_id": "gate-1", "remote_ip": "192.168.1.21", "last_seen": last_seen,
            "front_is_arrival": True,
        },
    }})
    devices = http_module._serialize_anpr_devices({"settings_store": settings})
    assert devices == [{
        "id": "anpr:front-drive", "type": "ANPR", "model": "Hikvision ANPR",
        "name": "Front Drive", "ip": "192.168.1.21", "online": True,
        "status": "online", "last_checked": last_seen,
    }]
    later = http_module.dt_util.now() + http_module.dt.timedelta(minutes=16)
    stale = http_module._serialize_anpr_devices({"settings_store": settings}, now=later)
    assert stale[0]["status"] == "awaiting_event"
    assert stale[0]["online"] is False


def test_camera_plate_mapping_can_be_updated_and_rejects_invalid_values(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {}, "guest_actions": {}, "anpr_cameras": {
        "drive": {"enabled": True, "front_is_arrival": True},
    }})
    settings.async_save = lambda: asyncio.sleep(0)
    hass = SimpleNamespace(data={"akuvox_ac": {
        "settings_store": settings,
        "users_store": SimpleNamespace(get=lambda *_args, **_kwargs: {}),
    }})

    class Request:
        app = {"hass": hass}
        headers = {}
        payload = {"operation": "set_camera_mapping", "camera_id": "drive", "front_is_arrival": False}

        async def json(self):
            return self.payload

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert response["args"][0] == {"ok": True}
    assert settings.data["anpr_cameras"]["drive"]["front_is_arrival"] is False

    Request.payload = {"operation": "set_camera_mapping", "camera_id": "drive", "front_is_arrival": "false"}
    rejected = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert rejected["args"][0]["error"] == "plate direction mapping must be selected"


def test_device_setup_ui_offers_intercom_keypad_and_hikvision_anpr():
    root = Path(__file__).resolve().parents[1]
    dashboard = (root / "www" / "index.html").read_text(encoding="utf-8")
    for filename in ("settings.html", "settings-mob.html"):
        settings = (root / "www" / filename).read_text(encoding="utf-8")
        assert 'id="deviceSetupType"' in settings
        assert '<option value="Intercom">Intercom</option>' in settings
        assert '<option value="Keypad">Keypad</option>' in settings
        assert '<option value="ANPR">ANPR</option>' in settings
        assert 'id="anprManufacturer"' in settings and 'value="hikvision"' in settings
        assert 'id="anprDirectionMapping"' in settings
    assert "HIKVISION ANPR" in dashboard
    assert (root / "www" / "device-models" / "hikvision-anpr.svg").is_file()


def test_parse_hikvision_json_notification_and_reject_non_anpr():
    payload = json.dumps({"eventType": "ANPR", "eventState": "active", "ANPR": {"licensePlate": "xy34 zzz"}}).encode()
    parsed = parse_hikvision_notification(payload)
    assert parsed["license_plate"] == "XY34ZZZ"
    assert parse_hikvision_notification(b'{"eventType":"VMD","licensePlate":"XY34ZZZ"}') is None


def test_parse_hikvision_multipart_wrapped_xml_and_alternate_plate_name():
    payload = b'''--edge\r\nContent-Type: application/xml\r\n\r\n<EventNotificationAlert><eventType>ANPR</eventType><ANPR><plateNumber>ab12 cde</plateNumber></ANPR></EventNotificationAlert>\r\n--edge--'''
    assert parse_hikvision_notification(payload)["license_plate"] == "AB12CDE"


def test_parse_hikvision_rejects_oversized_or_malformed_payload():
    assert parse_hikvision_notification(b"<x>") is None
    assert parse_hikvision_notification(b"x" * 5_242_881) is None


def test_parse_hikvision_multipart_payload_with_binary_image_suffix():
    xml = b'<EventNotificationAlert><eventType>ANPR</eventType><ANPR><licensePlate>AB12CDE</licensePlate></ANPR></EventNotificationAlert>'
    payload = b'--boundary\r\nContent-Type: application/xml\r\n\r\n' + xml + b'\r\n--boundary\r\nContent-Type: image/jpeg\r\n\r\n\xff\xd8\xff\x00\xff\xd9'
    assert parse_hikvision_notification(payload)["license_plate"] == "AB12CDE"


def test_parse_hikvision_rejects_entity_expansion_payload():
    payload = b'<!DOCTYPE EventNotificationAlert [<!ENTITY x "ANPR">]><EventNotificationAlert><eventType>&x;</eventType></EventNotificationAlert>'
    assert parse_hikvision_notification(payload) is None


def test_action_configuration_requires_scoped_entry_and_domain_safe_entity():
    assert sanitize_guest_action_config({
        "action": "external_lights_on", "service": "light.turn_on",
        "entity_id": "light.drive", "entry_id": "gate-entry",
    }) == {
        "action": "external_lights_on", "mode": "service", "service": "light.turn_on",
        "entity_id": "light.drive", "entry_id": "gate-entry",
    }
    assert sanitize_guest_action_config({
        "action": "external_lights_on", "service": "light.turn_on",
        "entity_id": "light.drive",
    }) is None


def test_action_configuration_preserves_valid_state_sensor_mapping():
    assert sanitize_guest_action_config({
        "action": "gate_hold_open", "service": "script.turn_on",
        "entity_id": "script.hold_gate", "entry_id": "gate-entry",
        "state_entity": "switch.hold_gate_open", "active_state": "on",
    }) == {
        "action": "gate_hold_open", "mode": "service", "service": "script.turn_on",
        "entity_id": "script.hold_gate", "entry_id": "gate-entry",
        "state_entity": "switch.hold_gate_open", "active_state": "on",
    }
    assert sanitize_guest_action_config({
        "action": "gate_hold_open", "service": "script.turn_on",
        "entity_id": "script.hold_gate", "entry_id": "gate-entry",
        "state_entity": "switch.hold_gate_open;script.turn_on", "active_state": "on",
    }) is None


def test_guest_action_response_includes_state_for_paired_lighting_controls():
    actions = {
        "external_lights_on": {
            "action": "external_lights_on", "mode": "service",
            "service": "switch.turn_on", "entity_id": "switch.outside_lights",
            "entry_id": "gate-entry",
        },
        "external_lights_off": {
            "action": "external_lights_off", "mode": "service",
            "service": "switch.turn_off", "entity_id": "switch.outside_lights",
            "entry_id": "gate-entry",
        },
    }
    settings = SimpleNamespace(data={"guest_actions": actions})
    hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity_id: SimpleNamespace(state="on")))

    response = http_module._guest_action_response(
        set(actions), hass=hass, settings=settings
    )

    assert response["external_lights_state"] == "on"
    assert http_module._guest_action_response(
        {"external_lights_on"}, hass=hass, settings=settings
    )["external_lights_state"] is None


def test_camera_source_ip_is_validated():
    assert normalize_ip_address("192.168.1.20") == "192.168.1.20"
    assert normalize_ip_address("") == ""
    with pytest.raises(ValueError):
        normalize_ip_address("not-an-ip")


def test_hikvision_md5_digest_auth_matches_documented_http_host_scheme():
    header = (
        'Digest username="Mufasa", realm="testrealm@host.com", '
        'nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", uri="/dir/index.html", '
        'qop=auth, nc=00000001, cnonce="0a4f113b", '
        'response="6629fae49393a05397450978507c4ef1", algorithm=MD5'
    )
    ha1 = hikvision_digest_ha1("Mufasa", "testrealm@host.com", "Circle Of Life")
    assert verify_hikvision_digest(
        header, method="GET", uri="/dir/index.html", username="Mufasa",
        realm="testrealm@host.com", ha1=ha1, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093",
    )
    assert not verify_hikvision_digest(
        header, method="POST", uri="/dir/index.html", username="Mufasa",
        realm="testrealm@host.com", ha1=ha1, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093",
    )
    assert hikvision_digest_nonce_count(header) == 1
    assert hikvision_digest_nonce_count('Digest username="x", nc=1') is None


def test_guest_link_is_retrievable_to_admins_but_not_exposed_in_settings(monkeypatch):
    settings = SimpleNamespace(data={
        "guest_users": {}, "guest_actions": {
            "gate_open": {"action": "gate_open", "mode": "service", "service": "switch.turn_on", "entity_id": "switch.gate", "entry_id": "gate-entry"},
        }, "anpr_cameras": {},
    }, saved=0)

    async def save():
        settings.saved += 1

    settings.async_save = save
    users = SimpleNamespace(get=lambda user_id, default=None: {"name": "Steve"} if user_id == "HA001" else default)
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users, "gate-entry": {}}})

    class Request:
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"operation": "create_link", "user_id": "HA001", "actions": ["gate_open"]}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "https://example.ui.nabu.casa")
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    body = response["args"][0]
    user_key, secret = body["url"].split("#", 1)[1].split(".", 1)

    assert settings.saved == 1
    assert settings.data["guest_users"]["HA001"]["secret_hash"] != secret
    assert settings.data["guest_users"]["HA001"]["secret"] == secret
    assert settings.data["guest_users"]["HA001"]["user_key"] == user_key
    assert verify_guest_secret(user_key, settings.data["guest_users"]["HA001"]["user_hash"])
    assert verify_guest_secret(secret, settings.data["guest_users"]["HA001"]["secret_hash"])
    assert settings.data["guest_users"]["HA001"]["actions"] == ["gate_open"]
    assert body["url"].startswith("https://example.ui.nabu.casa/akuvox-ac/guest#")
    assert body["url"].count("#") == 1

    class GetLinkRequest:
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"operation": "get_link", "user_id": "HA001"}

    retrieved = asyncio.run(http_module.AkuvoxGuestAdmin().post(GetLinkRequest()))["args"][0]
    assert retrieved == {"ok": True, "available": True, "url": body["url"]}


def test_guest_link_uses_two_independent_long_secrets(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {"HA001": {"enabled": True}}, "guest_actions": {
        "gate_open": {"action":"gate_open", "mode":"service", "service":"switch.turn_on", "entity_id":"switch.gate", "entry_id":"gate-entry"},
    }, "anpr_cameras": {}}, async_save=lambda: asyncio.sleep(0))
    users = SimpleNamespace(get=lambda *_args, **_kwargs: {"name":"Debs"})
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store":settings, "users_store":users, "gate-entry":{}}})
    class Request:
        app = {"hass":hass}
        headers = {}
        async def json(self): return {"operation":"create_link", "user_id":"HA001", "actions":["gate_open"]}
    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "https://example.ui.nabu.casa")
    result = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))["args"][0]
    user_key, secret = result["url"].split("#", 1)[1].split(".", 1)
    assert len(user_key) == len(secret) == 43
    assert user_key != secret
    assert settings.data["guest_users"]["HA001"]["user_hash"] == hash_guest_secret(user_key)
    assert settings.data["guest_users"]["HA001"]["secret_hash"] == hash_guest_secret(secret)


def test_guest_gate_sensor_maps_on_to_open_and_off_to_closed():
    settings = SimpleNamespace(data={"guest_gate_state_entity":"switch.close_gate", "guest_actions":{}})
    for raw, expected in (("on", "open"), ("off", "closed"), ("unavailable", None)):
        hass = SimpleNamespace(states=SimpleNamespace(get=lambda _entity, value=raw: SimpleNamespace(state=value)))
        assert http_module._guest_gate_state(hass, settings) == expected


def test_guest_gate_safety_warning_requires_blocked_beam_and_inactive_opening_relays():
    settings = SimpleNamespace(data={"guest_actions": {
        "gate_open": {"action": "gate_open", "mode": "service", "service": "script.turn_on", "entity_id": "script.open_gate", "state_entity": "switch.open_gate", "active_state": "on"},
        "gate_hold_open": {"action": "gate_hold_open", "mode": "service", "service": "script.turn_on", "entity_id": "script.hold_gate", "state_entity": "switch.hold_gate_open", "active_state": "on"},
        "pedestrian_open": {"action": "pedestrian_open", "mode": "service", "service": "script.turn_on", "entity_id": "script.pedestrian_open", "state_entity": "switch.pedestrian_gate", "active_state": "on"},
    }})

    def hass_with_states(**states):
        return SimpleNamespace(states=SimpleNamespace(
            get=lambda entity_id: SimpleNamespace(state=states.get(entity_id, "unavailable"))
        ))

    safe_states = {
        "binary_sensor.gate_beam_input_0": "off",
        "switch.open_gate": "off",
        "switch.hold_gate_open": "off",
        "switch.pedestrian_gate": "off",
    }
    assert http_module._guest_gate_safety_blocked(hass_with_states(**safe_states), settings) is True

    held_open = dict(safe_states, **{"switch.hold_gate_open": "on"})
    assert http_module._guest_gate_safety_blocked(hass_with_states(**held_open), settings) is False

    opening = dict(safe_states, **{"switch.open_gate": "on"})
    assert http_module._guest_gate_safety_blocked(hass_with_states(**opening), settings) is False

    clear_beam = dict(safe_states, **{"binary_sensor.gate_beam_input_0": "on"})
    assert http_module._guest_gate_safety_blocked(hass_with_states(**clear_beam), settings) is False

    unknown_beam = dict(safe_states, **{"binary_sensor.gate_beam_input_0": "unavailable"})
    assert http_module._guest_gate_safety_blocked(hass_with_states(**unknown_beam), settings) is False


def test_guest_hold_open_active_reads_configured_state_or_default_relay():
    settings = SimpleNamespace(data={"guest_actions": {
        "gate_hold_open": {"state_entity": "switch.hold_gate_open", "active_state": "on"},
    }})
    for raw, expected in (("on", True), ("off", False), ("unavailable", False)):
        hass = SimpleNamespace(states=SimpleNamespace(
            get=lambda _entity, value=raw: SimpleNamespace(state=value)
        ))
        assert http_module._guest_gate_hold_open_active(hass, settings) is expected

    default_settings = SimpleNamespace(data={"guest_actions": {"gate_hold_open": {}}})
    default_hass = SimpleNamespace(states=SimpleNamespace(
        get=lambda entity: SimpleNamespace(state="on" if entity == "switch.hold_gate_open" else "unavailable")
    ))
    assert http_module._guest_gate_hold_open_active(default_hass, default_settings) is True


def test_guest_action_response_includes_gate_safety_warning_state():
    settings = SimpleNamespace(data={"guest_actions": {
        "gate_close": {"action": "gate_close", "mode": "service", "service": "script.turn_on", "entity_id": "script.close_gate"},
        "gate_hold_open": {"action": "gate_hold_open", "mode": "service", "service": "script.turn_on", "entity_id": "script.hold_gate", "state_entity": "switch.hold_gate_open"},
    }})
    states = {
        "binary_sensor.gate_beam_input_0": "off",
        "switch.hold_gate_open": "off",
    }
    hass = SimpleNamespace(states=SimpleNamespace(
        get=lambda entity_id: SimpleNamespace(state=states.get(entity_id, "unavailable"))
    ))

    response = http_module._guest_action_response(
        {"gate_close", "gate_hold_open"}, hass=hass, settings=settings
    )

    assert response["gate_safety_blocked"] is True
    assert response["gate_hold_open_active"] is False

    held_settings = SimpleNamespace(data={"guest_actions": {
        "gate_hold_open": {"state_entity": "switch.hold_gate_open", "active_state": "on"},
    }})
    held_states = dict(states, **{"switch.hold_gate_open": "on"})
    held_hass = SimpleNamespace(states=SimpleNamespace(
        get=lambda entity_id: SimpleNamespace(state=held_states.get(entity_id, "unavailable"))
    ))
    held_response = http_module._guest_action_response(
        {"gate_hold_open", "gate_close"}, hass=held_hass, settings=held_settings
    )
    assert held_response["gate_hold_open_active"] is True


def test_guest_safety_banner_is_rendered_under_guest_controls():
    from pathlib import Path

    page = (Path(http_module.STATIC_ROOT) / "guest_access.html").read_text(encoding="utf-8")
    script = (Path(http_module.STATIC_ROOT) / "guest_access.js").read_text(encoding="utf-8")

    assert '<div id="gateSafetyWarning"' in page
    assert page.index('id="controls"') < page.index('id="gateSafetyWarning"')
    assert "applyGateSafetyWarning" in script


def test_guest_link_retrieval_requires_admin(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {"HA001": {
        "enabled": True, "actions": ["gate_open"], "secret": "private-secret", "secret_hash": hash_guest_secret("private-secret"),
    }}, "guest_actions": {}, "anpr_cameras": {}})
    users = SimpleNamespace(get=lambda *_args, **_kwargs: {"name": "Debs"})
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users}})

    class Request:
        app = {"hass": hass}
        headers = {}
        async def json(self): return {"operation": "get_link", "user_id": "HA001"}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: False)
    result = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert result["kwargs"]["status"] == 403


def test_replacing_guest_link_revokes_old_secret_and_sessions(monkeypatch):
    old_secret = "old-secret-value"
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {"enabled": True, "actions": ["gate_open"], "secret_hash": hash_guest_secret(old_secret)}},
        "guest_actions": {
            "gate_open": {"action": "gate_open", "mode": "service", "service": "switch.turn_on", "entity_id": "switch.gate", "entry_id": "gate-entry"},
        }, "anpr_cameras": {},
    }, saved=0)
    async def save(): settings.saved += 1
    settings.async_save = save
    users = SimpleNamespace(get=lambda user_id, default=None: {"name": "Debs"} if user_id == "HA001" else default)
    root = {
        "settings_store": settings,
        "users_store": users,
        "gate-entry": {},
        "guest_sessions": {"active-session": {"user_id": "HA001"}},
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})

    class Request:
        app = {"hass": hass}
        headers = {}
        operation = "get_link"
        async def json(self):
            return {"operation": self.operation, "user_id": "HA001", "actions": ["gate_open"]}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "https://example.ui.nabu.casa")
    legacy = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))["args"][0]
    assert legacy == {"ok": True, "available": False, "rotation_required": True}
    Request.operation = "create_link"
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    body = response["args"][0]
    new_user_key, new_secret = body["url"].split("#", 1)[1].split(".", 1)

    assert settings.saved == 1
    assert not verify_guest_secret(old_secret, settings.data["guest_users"]["HA001"]["secret_hash"])
    assert verify_guest_secret(new_secret, settings.data["guest_users"]["HA001"]["secret_hash"])
    assert verify_guest_secret(new_user_key, settings.data["guest_users"]["HA001"]["user_hash"])
    assert "active-session" not in root["guest_sessions"]


def test_guest_link_requires_configured_public_https_before_rotating(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {}, "guest_actions": {
        "gate_open": {"action": "gate_open", "mode": "service", "service": "switch.turn_on", "entity_id": "switch.gate", "entry_id": "gate-entry"},
    }, "anpr_cameras": {}}, saved=0)
    settings.async_save = lambda: setattr(settings, "saved", settings.saved + 1) or asyncio.sleep(0)
    users = SimpleNamespace(get=lambda user_id, default=None: {"name": "Steve"} if user_id == "HA001" else default)
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users, "gate-entry": {}}})

    class Request:
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"operation": "create_link", "user_id": "HA001", "actions": ["gate_open"]}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "http://10.30.0.234:8123")
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert response["kwargs"]["status"] == 400
    assert "external HTTPS" in response["args"][0]["error"]
    assert settings.data["guest_users"] == {}
    assert settings.saved == 0


def test_guest_link_rejects_grants_without_global_action_configuration(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {}, "guest_actions": {}, "anpr_cameras": {}}, saved=0)
    settings.async_save = lambda: setattr(settings, "saved", settings.saved + 1) or asyncio.sleep(0)
    users = SimpleNamespace(get=lambda user_id, default=None: {"name": "Steve"} if user_id == "HA001" else default)
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users}})

    class Request:
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"operation": "create_link", "user_id": "HA001", "actions": ["gate_open"]}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "https://example.ui.nabu.casa")
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert response["kwargs"]["status"] == 400
    assert "Global guest action setup" in response["args"][0]["error"]
    assert settings.data["guest_users"] == {}
    assert settings.saved == 0


def test_hikvision_camera_credentials_are_digest_only_at_rest(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {}, "guest_actions": {}, "anpr_cameras": {}})
    settings.async_save = lambda: asyncio.sleep(0)
    users = SimpleNamespace(get=lambda *_args, **_kwargs: {})
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users, "gate-entry": {}}})

    class Request:
        app = {"hass": hass}
        headers = {}
        payload = {"operation": "create_camera", "camera_id": "drive", "display_name": "Drive ANPR", "manufacturer": "hikvision", "front_is_arrival": False, "entry_id": "gate-entry", "remote_ip": "192.168.1.20"}

        async def json(self):
            return self.payload

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    response = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    issued = response["args"][0]
    stored = settings.data["anpr_cameras"]["drive"]
    assert issued["authentication_method"] == "MD5digest"
    assert stored["digest_ha1"] == hikvision_digest_ha1(issued["username"], "Akuvox ANPR", issued["password"])
    assert issued["password"] not in str(settings.data)
    assert stored["manufacturer"] == "hikvision"
    assert stored["display_name"] == "Drive ANPR"
    assert stored["front_is_arrival"] is False
    Request.payload = {**Request.payload, "camera_id": "unsupported", "manufacturer": "other"}
    rejected = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request()))
    assert rejected["args"][0]["error"] == "unsupported ANPR manufacturer"


def test_guest_admin_rejects_non_admin_and_guest_bootstrap_rejects_http(monkeypatch):
    hass = SimpleNamespace(data={})

    class AdminRequest:
        app = {"hass": hass}
        headers = {}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: False)
    admin_result = asyncio.run(http_module.AkuvoxGuestAdmin().post(AdminRequest()))
    assert admin_result["kwargs"]["status"] == 403

    class InsecureRequest:
        secure = False
        app = {"hass": hass}
        headers = {}

    session_result = asyncio.run(http_module.AkuvoxGuestSession().post(InsecureRequest()))
    assert session_result["kwargs"]["status"] == 403


def test_guest_action_enforces_origin_and_runs_only_granted_action(monkeypatch):
    device_secret = "D" * 43
    device_id = hash_guest_secret(device_secret)
    profile = {"name": "Steve", "status": "active"}
    users = SimpleNamespace(get=lambda user_id, default=None: profile if user_id == "HA001" else default)
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {"enabled": True, "actions": ["gate_open"], "devices": {device_id: {"approved": True, "label": "iPhone browser", "user_agent": "test UA"}}}}, "anpr_cameras": {},
        "guest_actions": {"gate_open": {"action": "gate_open", "mode": "akuvox", "entry_id": "gate-entry", "relay": "1"}},
    })
    session_key = hash_guest_secret("guest-session")
    root = {
        "settings_store": settings,
        "users_store": users,
        "guest_sessions": {session_key: {"user_id": "HA001", "device_id": device_id, "actions": ["gate_open"], "expires_at": 4_000_000_000, "last_actions": []}},
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})
    calls = []

    async def open_gate(*args, **kwargs):
        calls.append(kwargs)
        return {"ok": True}

    monkeypatch.setattr(http_module, "async_open_gate", open_gate)

    class Request:
        app = {"hass": hass}
        secure = True
        scheme = "https"
        host = "ha.example.test"
        content_type = "application/json"
        headers = {"Origin": "https://ha.example.test"}
        cookies = {"akuvox_guest_session": "guest-session"}

        async def json(self):
            return {"action": "gate_open", "location": {"latitude": 51.5, "longitude": -0.1, "accuracy": 8}}

        def get(self, key, default=None):
            return default

    response = asyncio.run(http_module.AkuvoxGuestAction().post(Request()))
    assert response["args"][0] == {
        "ok": True, "gate_state": None, "gate_safety_blocked": False,
        "gate_hold_open_active": False,
        "custom_toggle_states": {},
    }
    assert calls[0]["triggered_by_id"] == "HA001"
    assert calls[0]["event_label"] == "Steve opened the gate"
    assert calls[0]["event_metadata"]["GuestDevice"] == "iPhone browser"
    assert calls[0]["event_metadata"]["LocationStatus"] == "captured"
    assert "latitude" not in calls[0]["event_metadata"] and "longitude" not in calls[0]["event_metadata"]

    Request.headers = {"Origin": "https://attacker.example"}
    rejected = asyncio.run(http_module.AkuvoxGuestAction().post(Request()))
    assert rejected["kwargs"]["status"] == 403
    assert len(calls) == 1


def test_hikvision_webhook_checks_camera_secret_and_ip_then_matches_active_plate(monkeypatch):
    password = "camera-test-password"
    username = "camera-drive"
    realm = "Akuvox ANPR"
    profile = {"name": "Steve", "status": "active", "license_plate": ["AB12 CDE"], "groups": ["Default"]}
    users = SimpleNamespace(all=lambda: {"HA001": profile})
    settings = SimpleNamespace(data={
        "guest_users": {}, "guest_actions": {},
        "anpr_cameras": {"drive": {"username": username, "digest_ha1": hikvision_digest_ha1(username, realm, password), "realm": realm, "entry_id": "gate-entry", "enabled": True, "remote_ip": "192.168.1.20"}},
    }, get_credential_prompts=lambda: {"anpr": True})
    stored_events = []

    class HistoryStore:
        async def async_add_event(self, event, event_id):
            stored_events.append((event, event_id))

    root = {"settings_store": settings, "users_store": users, "anpr_history_store": HistoryStore(), "gate-entry": {"options": {"participate_in_sync": True, "sync_groups": ["Default"]}}}
    hass = SimpleNamespace(data={"akuvox_ac": root})
    called = []

    async def open_gate(*args, **kwargs):
        called.append(kwargs)
        return {"ok": True, "entry_id": "gate-entry"}

    monkeypatch.setattr(http_module, "async_open_gate", open_gate)
    body = b"<EventNotificationAlert><eventType>ANPR</eventType><eventState>active</eventState><ANPR><licensePlate>AB12 CDE</licensePlate></ANPR></EventNotificationAlert>"

    class Content:
        async def read(self, _limit):
            return body

    class Request:
        app = {"hass": hass}
        headers = {}
        remote = "192.168.1.20"
        secure = False
        method = "POST"
        path = "/api/akuvox_ac/anpr/drive"
        rel_url = SimpleNamespace(raw_path=path)
        content_length = len(body)
        content = Content()

    challenge = asyncio.run(http_module.AkuvoxHikvisionANPR().post(Request(), "drive"))
    assert challenge.kwargs["status"] == 401
    nonce = re.search(r'nonce="([^"]+)"', challenge.kwargs["headers"]["WWW-Authenticate"]).group(1)
    cnonce = "client-random"
    nonce_count = "00000001"
    uri = Request.path
    ha1 = hikvision_digest_ha1(username, realm, password)
    ha2 = hashlib.md5(f"POST:{uri}".encode(), usedforsecurity=False).hexdigest()
    response_hash = hashlib.md5(
        f"{ha1}:{nonce}:{nonce_count}:{cnonce}:auth:{ha2}".encode(), usedforsecurity=False
    ).hexdigest()
    Request.headers = {"Authorization": (
        f'Digest username="{username}", realm="{realm}", nonce="{nonce}", uri="{uri}", '
        f'qop=auth, nc={nonce_count}, cnonce="{cnonce}", response="{response_hash}", algorithm=MD5'
    )}
    result = asyncio.run(http_module.AkuvoxHikvisionANPR().post(Request(), "drive"))
    assert result["args"][0] == {"ok": True, "matched": True, "direction": "arrived", "access_granted": True, "entry_id": "gate-entry"}
    assert stored_events[0][0]["plate"] == "AB12CDE"
    assert called[0]["triggered_by_name"] == "Steve"
    assert called[0]["event_label"] == "Steve arrived (ANPR)"

    Request.remote = "192.168.1.21"
    denied = asyncio.run(http_module.AkuvoxHikvisionANPR().post(Request(), "drive"))
    assert denied["kwargs"]["status"] == 403
    assert len(called) == 1


def test_anpr_does_not_bypass_paused_user_or_sync_group_policy(monkeypatch):
    profile = {"name": "Steve", "status": "active", "license_plate": ["AB12CDE"], "groups": ["Other"], "paused": True}
    settings = SimpleNamespace(get_credential_prompts=lambda: {"anpr": True})
    root = {"gate": {"options": {"participate_in_sync": True, "sync_groups": ["Default"]}}}

    assert not http_module._anpr_user_is_allowed_for_device(profile, root, "gate", settings)
    profile["paused"] = False
    assert not http_module._anpr_user_is_allowed_for_device(profile, root, "gate", settings)
    profile["groups"] = ["Default"]
    assert http_module._anpr_user_is_allowed_for_device(profile, root, "gate", settings)
    assert not http_module._anpr_user_is_allowed_for_device(
        profile, root, "gate", SimpleNamespace(get_credential_prompts=lambda: {"anpr": False})
    )


def test_dashboard_guest_controls_are_scoped_to_linked_user(monkeypatch):
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {"enabled": True, "actions": ["gate_open"]}},
        "guest_actions": {
            "gate_open": {"action": "gate_open", "mode": "akuvox", "entry_id": "gate", "relay": "1"},
            "gate_close": {"action": "gate_close", "mode": "service", "service": "switch.turn_off", "entity_id": "switch.gate", "entry_id": "gate"},
        },
    })
    users = SimpleNamespace(get=lambda user_id, default=None: {"name": "Steve", "status": "active"} if user_id == "HA001" else default)
    root = {"settings_store": settings, "users_store": users, "gate": {}}
    hass = SimpleNamespace(data={"akuvox_ac": root})
    monkeypatch.setattr(http_module, "_request_is_admin", lambda *_: False)

    visible = http_module._dashboard_guest_controls(
        hass, SimpleNamespace(), root, {"user_id": "HA001"}
    )
    assert [action["id"] for action in visible] == ["gate_open"]
    assert http_module._dashboard_guest_controls(hass, SimpleNamespace(), root, None) == []
    settings.data["guest_users"]["HA001"]["enabled"] = False
    assert http_module._dashboard_guest_controls(hass, SimpleNamespace(), root, {"user_id": "HA001"}) == []


def test_manual_guest_control_event_is_recorded_for_alert_flow():
    calls = []

    class Coordinator:
        device_name = "Gate"
        health = {}

        async def async_handle_manual_event(self, event):
            calls.append(event)

    hass = SimpleNamespace(data={"akuvox_ac": {"access_history": http_module.AccessHistory()}})
    root = {"gate-entry": {"coordinator": Coordinator(), "device_name": "Gate"}}
    asyncio.run(http_module._record_guest_action(
        hass, root, entry_id="gate-entry", user_id="HA001", user_name="Steve", action="gate_hold_open"
    ))

    assert calls[0]["Event"] == "Steve held the gate open"
    assert calls[0]["Result"] == "Access Granted"
    assert calls[0]["UserID"] == "HA001"
    assert calls[0]["GuestAction"] == "gate_hold_open"


@pytest.mark.parametrize("action", ["external_lights_on", "external_lights_off"])
def test_guest_light_action_is_logged_without_notifications(action):
    calls = []

    class Coordinator:
        device_name = "Gate"
        health = {}

        async def async_handle_manual_event(self, event):
            calls.append(dict(event))

    hass = SimpleNamespace(data={"akuvox_ac": {"access_history": http_module.AccessHistory()}})
    root = {"gate-entry": {"coordinator": Coordinator(), "device_name": "Gate"}}
    asyncio.run(http_module._record_guest_action(
        hass, root, entry_id="gate-entry", user_id="HA001", user_name="Debs", action=action
    ))

    assert calls[0]["GuestAction"] == action
    assert calls[0]["_skip_notifications"] is True


def test_anpr_departure_is_logged_without_opening_gate(monkeypatch):
    events = []

    class Coordinator:
        async def async_handle_manual_event(self, event):
            events.append(dict(event))

    root = {"gate": {"coordinator": Coordinator()}}
    hass = SimpleNamespace()
    monkeypatch.setattr(http_module, "_ingest_history_event", lambda _hass, event: events.append(dict(event)))
    asyncio.run(http_module._record_anpr_departure(
        hass, root, entry_id="gate", user_id="HA001", user_name="Steve", camera_name="Rear Camera"
    ))
    assert events[0]["Event"] == "Steve left"
    assert events[0]["Result"] == "Vehicle Left"


def test_dashboard_control_endpoint_rechecks_linked_users_action_grant(monkeypatch):
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {"enabled": True, "actions": ["gate_open"]}},
        "guest_actions": {"gate_open": {"action": "gate_open", "mode": "akuvox", "entry_id": "gate-entry", "relay": "1"}},
    })
    profile = {"name": "Steve", "status": "active"}
    users = SimpleNamespace(get=lambda user_id, default=None: profile if user_id == "HA001" else default)
    root = {"settings_store": settings, "users_store": users, "gate-entry": {}}
    hass = SimpleNamespace(data={"akuvox_ac": root})
    self_service = {"user_id": "HA001", "ha_user_name": "Steve"}
    executed = []

    async def impersonation(*_args, **_kwargs):
        return {"active": False, "is_admin": False}

    async def execute(*_args, **kwargs):
        executed.append(kwargs)

    monkeypatch.setattr(http_module, "_request_can_access_dashboard", lambda *_: True)
    monkeypatch.setattr(http_module, "_request_is_admin", lambda *_: False)
    monkeypatch.setattr(http_module, "_dashboard_impersonation_payload", impersonation)
    monkeypatch.setattr(http_module, "_effective_self_service_context", lambda *_args, **_kwargs: self_service)
    monkeypatch.setattr(http_module, "_execute_configured_guest_action", execute)

    class Request(dict):
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"action": "dashboard_guest_action", "payload": {"action_id": "gate_open"}}

    request = Request(context=None)
    result = asyncio.run(http_module.AkuvoxUIAction().post(request))
    assert result["args"][0] == {"ok": True, "custom_toggle_states": {}}
    assert executed[0]["user_id"] == "HA001"

    settings.data["guest_users"]["HA001"]["actions"] = ["gate_close"]
    denied = asyncio.run(http_module.AkuvoxUIAction().post(request))
    assert denied["kwargs"]["status"] == 403
    assert len(executed) == 1


def test_guest_and_dashboard_control_pages_are_wired_without_exposing_secrets():
    www = Path(http_module.STATIC_ROOT)
    guest_html = (www / "guest_access.html").read_text(encoding="utf-8")
    guest_js = (www / "guest_access.js").read_text(encoding="utf-8")
    settings_html = (www / "settings.html").read_text(encoding="utf-8")
    guest_settings_html = (www / "guest_settings.html").read_text(encoding="utf-8")
    dashboard_html = (www / "index.html").read_text(encoding="utf-8")
    assert '/api/akuvox_ac/guest/session' in guest_js
    assert "history.replaceState" not in guest_js
    assert "sessionStorage.getItem('akuvox_guest_link_secret')" in guest_js
    assert "sessionStorage.setItem('akuvox_guest_link_secret', fragment)" in guest_js
    assert 'id="guestAccessCard"' not in settings_html
    assert 'id="guestActionConfigCard"' not in settings_html
    assert 'href="/akuvox-ac/guest-settings"' in settings_html
    assert 'id="guestUser"' in guest_settings_html
    assert 'id="actionCards"' in guest_settings_html
    assert "akuvox_guest_links_by_user" in guest_settings_html
    assert "operation:'get_link'" in guest_settings_html
    assert "set_custom_toggle" in guest_settings_html
    assert 'id="pageTitle"' in guest_settings_html
    assert 'id="resetLockouts"' in guest_settings_html
    assert 'id="gateEntity"' in guest_settings_html
    assert "anprCreateBtn" in settings_html
    assert "refreshSelectedLink" in guest_settings_html
    mobile_settings = (www / "settings-mob.html").read_text(encoding="utf-8")
    assert 'href="/akuvox-ac/guest-settings"' in mobile_settings
    assert "hasLightsToggle" in guest_js
    assert "Outside lights" in guest_js
    assert "lightsState === 'on' ? 'ON'" in guest_js
    assert "Open gate" in guest_js
    assert "Hold gate open" in guest_js
    assert "Pedestrian gate" in guest_js
    assert "Close gate" in guest_js
    assert "hasGateToggle" in guest_js
    assert "hasHoldClose" in guest_js
    assert "!gateHoldOpenActive" in guest_js
    assert "gateHoldOpenActive" in guest_js
    assert "gate_hold_open_active" in guest_js
    assert "gate_state" in guest_js
    assert "user_hash" in guest_js
    assert 'id="guestGreeting"' in guest_html
    assert 'id="guestPageTitle"' in guest_html
    assert "external_lights_state" in guest_js
    assert 'button.lights-toggle[data-lights-state="on"]' in guest_html
    assert "grid-template-columns:repeat(2,minmax(0,1fr))" in guest_html
    assert "icon.className = 'icon'" in guest_js
    assert 'id="dashboardGuestControls"' in dashboard_html
    assert "renderGuestControls(state.guest_controls)" in dashboard_html
    assert "localStorage.setItem('akuvox_guest_link_secret'" not in guest_js
    assert "secret=" not in guest_html
    assert sanitize_guest_action_config({
        "action": "gate_close", "service": "homeassistant.turn_off",
        "entity_id": "switch.gate", "entry_id": "gate-entry",
    }) is None


def test_guest_link_lockout_starts_after_five_failures_and_can_be_reset():
    settings = SimpleNamespace(data={"guest_ip_lockouts":{}}, async_save=lambda: asyncio.sleep(0))
    ip_digest = hashlib.sha256(b"192.0.2.44").hexdigest()
    async def exercise():
        for _ in range(4):
            assert await http_module._record_guest_link_failure(settings, ip_digest, 1000) is True
        assert settings.data["guest_ip_lockouts"][ip_digest]["locked_until"] == 0
        assert await http_module._record_guest_link_failure(settings, ip_digest, 1000) is True
        return settings.data["guest_ip_lockouts"][ip_digest]["locked_until"]
    assert asyncio.run(exercise()) == 2800
    assert list(settings.data["guest_ip_lockouts"]) == [hashlib.sha256(b"192.0.2.44").hexdigest()]
    assert "192.0.2.44" not in str(settings.data)
    settings.data["guest_ip_lockouts"].clear()
    assert not settings.data["guest_ip_lockouts"]


def test_guest_link_lockout_blocks_correct_link_until_admin_reset(monkeypatch):
    user_key, secret = "U" * 43, "S" * 43
    device_secret = "D" * 43
    device_id = hash_guest_secret(device_secret)
    settings = SimpleNamespace(data={"guest_users":{"HA001":{
        "enabled":True, "user_hash":hash_guest_secret(user_key), "secret_hash":hash_guest_secret(secret), "actions":["gate_open"],
        "devices": {device_id: {"approved": True}},
    }}, "guest_actions":{"gate_open":{"action":"gate_open", "mode":"service", "service":"switch.turn_on", "entity_id":"switch.gate", "entry_id":"gate-entry"}}, "guest_ip_lockouts":{}}, async_save=lambda: asyncio.sleep(0))
    users = SimpleNamespace(get=lambda *_args, **_kwargs: {"name":"Debs"})
    hass = SimpleNamespace(data={"akuvox_ac":{"settings_store":settings, "users_store":users}})
    class Response:
        def __init__(self, payload, status=200): self.payload, self.status, self.headers = payload, status, {}
        def set_cookie(self, *_args, **_kwargs): pass
    monkeypatch.setattr(http_module.web, "json_response", lambda payload, status=200: Response(payload, status))
    class Request:
        app = {"hass":hass}
        secure = True
        remote = "192.0.2.88"
        body = {}
        async def json(self): return self.body
    request = Request()
    async def attempt():
        for _ in range(5):
            request.body = {"user_hash":"wrong", "secret":"wrong"}
            assert (await http_module.AkuvoxGuestSession().post(request)).status == 401
        request.body = {"user_hash":user_key, "secret":secret, "device_id":device_secret}
        assert (await http_module.AkuvoxGuestSession().post(request)).status == 429
        class AdminRequest:
            app = {"hass":hass}
            headers = {}
            async def json(self): return {"operation":"reset_guest_lockouts"}
        monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
        reset = await http_module.AkuvoxGuestAdmin().post(AdminRequest())
        assert reset.payload == {"ok":True}
        assert (await http_module.AkuvoxGuestSession().post(request)).status == 200
    asyncio.run(attempt())


def test_mobile_user_editor_has_per_user_guest_access_controls_without_secret_api_fields():
    www = Path(http_module.STATIC_ROOT)
    users_html = (www / "users-mob.html").read_text(encoding="utf-8")
    http_source = Path(http_module.__file__).read_text(encoding="utf-8")
    save_handler = users_html.split("async function saveGuestAccessForCurrentUser(){", 1)[1].split(
        "\nfunction sanitizeImpersonation", 1
    )[0]
    assert "const uniqueActions = [...new Set(actions)];" in save_handler
    assert 'id="guest_access_enabled"' in users_html
    assert 'Enable guest access for this user' in users_html
    assert 'id="guestAccessUserOptions" hidden' in users_html
    assert 'id="guestAccessUserActions"' in users_html
    assert 'id="copyGuestAccessUserLinkBtn"' in users_html
    assert 'id="showGuestAccessUserLinkBtn"' in users_html
    assert "createGuestAccessLinkOnThisDevice" in users_html
    assert "operation:'get_link'" in users_html
    assert "removeGuestAccessLink" in users_html
    assert 'id="removeGuestAccessUserLinkBtn"' in users_html
    assert "void loadGuestLinkForCurrentUser()" in users_html
    assert "operation:'create_link'" in users_html
    assert "operation:'set_grants'" in users_html
    assert "operation:'revoke_link'" in users_html
    assert "akuvox_guest_links_by_user" in users_html
    assert '"has_link": bool(value.get("secret_hash"))' in http_source
    assert '"secret_hash": value.get("secret_hash")' not in http_source


def test_admin_settings_expose_only_guest_link_presence_not_secret(monkeypatch):
    settings = SimpleNamespace(data={
        "guest_users": {"HA014": {"enabled": True, "actions": ["gate_open"], "secret_hash": "private-hash", "secret":"private-value"}},
        "guest_actions": {}, "anpr_cameras": {},
    })
    root = {"settings_store": settings}
    hass = SimpleNamespace(data={http_module.DOMAIN: root})
    monkeypatch.setattr(http_module, "_request_can_access_dashboard", lambda *_: True)
    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    monkeypatch.setattr(http_module, "_serialize_devices", lambda *_: ([], False))
    async def empty_payload(*_args, **_kwargs):
        return {}
    monkeypatch.setattr(http_module, "_dashboard_access_payload", empty_payload)
    monkeypatch.setattr(http_module, "_dashboard_impersonation_payload", empty_payload)
    monkeypatch.setattr(http_module, "_settings_event_visibility_payload", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(http_module.web, "json_response", lambda payload, **_kwargs: payload)

    class Request:
        app = {"hass": hass}

    response = asyncio.run(http_module.AkuvoxUISettings().get(Request()))
    user = response["guest_configuration"]["users"]["HA014"]
    assert user == {"enabled": True, "has_link": True, "actions": ["gate_open"], "devices": []}
    assert "secret_hash" not in str(response)
    assert "private-value" not in str(response)


def test_guest_settings_action_setup_binds_only_generated_action_cards():
    html = (Path(http_module.STATIC_ROOT) / "guest_settings.html").read_text(encoding="utf-8")

    assert "document.getElementById('actionCards').querySelectorAll('.action-card[data-action]')" in html
    assert "document.querySelectorAll('.action-card').forEach(card=>{const c=cfgs" not in html
