from datetime import datetime, timezone

from custom_components.akuvox_ac import http as http_module


def test_guest_device_is_pending_admin_approval_and_secret_is_only_stored_as_hash():
    guest = {}
    device_secret = "browser-key-" + "x" * 40

    result = http_module._register_guest_device(
        guest,
        device_secret,
        {"user_agent": "Mobile browser", "platform": "iOS", "language": "en-GB"},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "pending"
    saved = guest["devices"][result["id"]]
    assert saved["approved"] is False
    assert saved["platform"] == "iOS"
    assert device_secret not in str(guest)


def test_guest_device_registration_caps_all_pending_and_approved_devices_at_five():
    guest = {"devices": {f"device-{index}": {"approved": index < 4} for index in range(5)}}

    result = http_module._register_guest_device(
        guest,
        "sixth-device-" + "x" * 40,
        {},
        datetime(2026, 12, 11, 12, tzinfo=timezone.utc),
    )

    assert result["status"] == "limit"
    assert len(guest["devices"]) == 5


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


def test_guest_settings_expose_device_controls_and_optional_location_consent():
    from pathlib import Path

    html = (Path(http_module.STATIC_ROOT) / "guest_settings.html").read_text(encoding="utf-8")
    guest_page = (Path(http_module.STATIC_ROOT) / "guest_access.html").read_text(encoding="utf-8")

    assert 'id="guestDevices"' in html
    assert "Approve device" in html
    assert "Remove device" in html
    assert 'id="shareLocation"' in guest_page
    assert "Location is optional" in guest_page
