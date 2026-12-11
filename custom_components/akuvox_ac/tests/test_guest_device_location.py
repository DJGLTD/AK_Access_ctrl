from datetime import datetime, timezone
import asyncio
from types import SimpleNamespace

from custom_components.akuvox_ac import http as http_module
from custom_components.akuvox_ac.guest_access import hash_guest_secret


def test_guest_device_is_automatically_approved_and_secret_is_only_stored_as_hash():
    # The per-user link registers browsers automatically, up to the configured cap.
    guest = {"devices": {}}
    device_secret = "browser-key-" + "x" * 40

    result = http_module._register_guest_device(
        guest,
        device_secret,
        {"user_agent": "Mobile browser", "platform": "iOS", "language": "en-GB"},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "approved"
    saved = guest["devices"][result["id"]]
    assert saved["approved"] is True
    assert saved["platform"] == "iOS"
    assert device_secret not in str(guest)


def test_existing_pending_browser_is_automatically_approved_on_next_visit():
    device_secret = "browser-key-" + "z" * 40
    device_id = hash_guest_secret(device_secret)
    guest = {"devices": {device_id: {"approved": False}}}

    result = http_module._register_guest_device(
        guest,
        device_secret,
        {},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "approved"
    assert result["upgraded"] is True
    assert guest["devices"][device_id]["approved"] is True


def test_pre_device_approval_guest_link_keeps_first_browser_working():
    guest = {"enabled": True, "secret_hash": "legacy-link"}
    device_secret = "browser-key-" + "y" * 40

    result = http_module._register_guest_device(
        guest,
        device_secret,
        {"user_agent": "iPhone Safari", "platform": "iOS"},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "approved"
    assert result["record"]["approved"] is True
    assert len(guest["devices"]) == 1


def test_desktop_settings_system_users_and_diagnostics_use_compact_adaptive_grids():
    from pathlib import Path

    html = (Path(http_module.STATIC_ROOT) / "settings.html").read_text(encoding="utf-8")

    assert "#systemSettings .settings-grid > .card:last-child{grid-column:span 1" in html
    assert "#userSettings{max-width:76rem" in html
    assert "#diagnosticsSettings{max-width:58rem" in html
    assert "#alertsContainer{max-height:min(65vh,48rem);overflow:auto" in html
    assert "@media (max-width: 1100px)" in html


def test_guest_device_registration_caps_all_pending_and_approved_devices_at_three():
    assert http_module.GUEST_DEVICE_LIMIT == 3
    guest = {"devices": {f"device-{index}": {"approved": index < 2} for index in range(3)}}

    result = http_module._register_guest_device(
        guest,
        "fourth-device-" + "x" * 40,
        {},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "limit"
    assert len(guest["devices"]) == 3


def test_approved_device_can_resume_and_refreshes_last_seen():
    device_secret = "browser-key-" + "x" * 40
    guest = {}
    first_seen = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
    registered = http_module._register_guest_device(guest, device_secret, {}, first_seen)
    guest["devices"][registered["id"]]["approved"] = True
    next_seen = datetime(2026, 12, 11, 13, tzinfo=timezone.utc)

    result = http_module._register_guest_device(guest, device_secret, {}, next_seen)

    assert result["status"] == "approved"
    assert guest["devices"][result["id"]]["last_seen"] == next_seen.isoformat()


def test_guest_location_is_reduced_to_rounded_distance_and_accuracy():
    settings = type("Settings", (), {"data": {
        "guest_property_latitude": 51.5007,
        "guest_property_longitude": -0.1246,
        "guest_geofence_radius_m": 100,
    }})()

    result = http_module._guest_location_event_fields(
        {"latitude": 51.5007, "longitude": -0.1246, "accuracy": 8}, settings
    )

    assert result["LocationStatus"] == "captured"
    assert result["LocationRelation"] == "within property area"
    assert result["LocationDistanceM"] == 0
    assert result["LocationAccuracyM"] == 10
    assert "latitude" not in result and "longitude" not in result


def test_guest_location_without_consent_is_logged_as_not_shared():
    settings = type("Settings", (), {"data": {}})()

    assert http_module._guest_location_event_fields(None, settings) == {
        "LocationStatus": "not shared"
    }


def test_invalid_guest_location_is_not_persisted():
    settings = type("Settings", (), {"data": {}})()

    result = http_module._guest_location_event_fields(
        {"latitude": 999, "longitude": 0, "accuracy": 5}, settings
    )

    assert result == {"LocationStatus": "unavailable"}


def test_guest_settings_expose_device_controls_without_a_location_checkbox_and_refresh_devices():
    from pathlib import Path

    html = (Path(http_module.STATIC_ROOT) / "guest_settings.html").read_text(encoding="utf-8")
    guest_page = (Path(http_module.STATIC_ROOT) / "guest_access.html").read_text(encoding="utf-8")

    assert 'id="guestDevices"' in html
    assert "Approve device" in html
    assert "Remove device" in html
    assert 'id="shareLocation"' not in guest_page
    assert "may ask to share your location when you tap a control" in guest_page
    assert "await requestedLocation()" in (Path(http_module.STATIC_ROOT) / "guest_access.js").read_text(encoding="utf-8")
    assert "function refreshRegisteredDevices()" in html
    assert "window.setInterval(refreshRegisteredDevices,10000)" in html
    assert "Registered browsers" in html
    assert "/3 slots" in html


def test_guest_device_is_approved_on_first_visit_and_revocation_ends_session(monkeypatch):
    user_key, link_secret, device_secret = "U" * 43, "S" * 43, "D" * 43
    device_id = hash_guest_secret(device_secret)
    events = []
    saves = []

    class Coordinator:
        device_name = "Gate"

        async def async_handle_manual_event(self, event):
            events.append(dict(event))

    profile = {"name": "Debs", "status": "active", "schedule_name": "24/7 Access"}
    users = SimpleNamespace(get=lambda *_args, **_kwargs: profile)
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {
            "enabled": True,
            "user_hash": hash_guest_secret(user_key),
            "secret_hash": hash_guest_secret(link_secret),
            "actions": ["gate_open"],
            "devices": {},
        }},
        "guest_actions": {"gate_open": {
            "action": "gate_open", "mode": "service", "service": "switch.turn_on",
            "entity_id": "switch.gate", "entry_id": "gate-entry",
        }},
        "guest_ip_lockouts": {},
    }, async_save=lambda: _save(saves))
    root = {
        "settings_store": settings,
        "users_store": users,
        "access_history": http_module.AccessHistory(),
        "gate-entry": {"coordinator": Coordinator(), "device_name": "Gate"},
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})

    async def json_response(payload, status=200, **_kwargs):
        return payload, status

    class Response:
        def __init__(self, payload, status=200):
            self.payload, self.status, self.headers = payload, status, {}

        def set_cookie(self, _name, value, **_kwargs):
            self.cookie = value

    monkeypatch.setattr(http_module.web, "json_response", lambda payload, status=200, **_kwargs: Response(payload, status))
    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_args: True)
    monkeypatch.setattr(http_module, "get_url", lambda *_args, **_kwargs: "https://ha.example.test")

    class SessionRequest:
        app = {"hass": hass}
        secure = True
        remote = "192.0.2.90"

        async def json(self):
            return {
                "user_hash": user_key,
                "secret": link_secret,
                "device_id": device_secret,
                "device_metadata": {"user_agent": "iPhone Safari", "platform": "iOS", "language": "en-GB"},
            }

    accepted = asyncio.run(http_module.AkuvoxGuestSession().post(SessionRequest()))
    assert accepted.status == 200
    assert settings.data["guest_users"]["HA001"]["devices"][device_id]["approved"] is True
    assert events[0]["GuestDevice"] == "iPhone browser"
    assert events[0]["GuestBrowserPlatform"] == "iOS"
    assert accepted.payload["actions"][0]["id"] == "gate_open"

    session_hash = hash_guest_secret(accepted.cookie)
    assert session_hash in root["guest_sessions"]

    class AdminRequest:
        app = {"hass": hass}
        headers = {}

        async def json(self):
            return {"operation": "revoke_device", "user_id": "HA001", "device_id": device_id}

    revoked = asyncio.run(http_module.AkuvoxGuestAdmin().post(AdminRequest()))
    assert revoked.payload == {"ok": True}
    assert session_hash not in root["guest_sessions"]


async def _save(calls):
    calls.append(True)


def test_guest_location_settings_validate_coordinates_and_radius(monkeypatch):
    settings = SimpleNamespace(data={"guest_users": {}, "guest_actions": {}, "anpr_cameras": {}}, async_save=lambda: asyncio.sleep(0))
    users = SimpleNamespace(get=lambda *_args, **_kwargs: {"name": "Debs"})
    hass = SimpleNamespace(data={"akuvox_ac": {"settings_store": settings, "users_store": users}})
    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_args: True)
    monkeypatch.setattr(http_module.web, "json_response", lambda payload, status=200, **_kwargs: (payload, status))

    class Request:
        app = {"hass": hass}
        headers = {}

        def __init__(self, payload):
            self.payload = payload

        async def json(self):
            return self.payload

    invalid, invalid_status = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request({
        "operation": "set_guest_location_settings", "latitude": "91", "longitude": "-0.1", "radius_m": 100,
    })))
    assert invalid_status == 400
    assert "guest_property_latitude" not in settings.data

    valid, valid_status = asyncio.run(http_module.AkuvoxGuestAdmin().post(Request({
        "operation": "set_guest_location_settings", "latitude": "51.5", "longitude": "-0.1", "radius_m": 250,
    })))
    assert valid_status == 200
    assert valid == {"ok": True}
    assert settings.data["guest_geofence_radius_m"] == 250
