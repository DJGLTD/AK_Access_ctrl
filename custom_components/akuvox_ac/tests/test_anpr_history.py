from custom_components.akuvox_ac.anpr_history import build_vehicle_summary, normalize_anpr_event
from custom_components.akuvox_ac import http as http_module
from custom_components.akuvox_ac import integration as integration_module
import asyncio
from types import SimpleNamespace


def test_normalize_anpr_event_keeps_unknown_vehicle_and_minimizes_fields():
    event = normalize_anpr_event(
        {
            "plate": " ab12 cde ",
            "timestamp": "2026-12-01T09:00:00+00:00",
            "direction": "arrived",
            "camera_id": "drive",
            "camera_name": "Driveway",
            "result": "unassigned",
        },
        event_id="abc123",
    )

    assert event == {
        "event_id": "abc123",
        "plate": "AB12CDE",
        "timestamp": "2026-12-01T09:00:00+00:00",
        "direction": "arrived",
        "camera_id": "drive",
        "camera_name": "Driveway",
        "result": "unassigned",
        "user_id": "",
        "user_name": "",
    }
    assert "raw_body" not in event


def test_vehicle_summary_groups_plates_and_reports_latest_event():
    events = [
        {"plate": "AB12CDE", "timestamp": "2026-11-30T08:00:00+00:00", "direction": "left", "camera_name": "Driveway", "result": "unassigned", "user_name": ""},
        {"plate": "XY34ZZZ", "timestamp": "2026-11-30T07:00:00+00:00", "direction": "arrived", "camera_name": "Road", "result": "granted", "user_name": "Pat"},
        {"plate": "AB12CDE", "timestamp": "2026-12-01T09:00:00+00:00", "direction": "arrived", "camera_name": "Driveway", "result": "unassigned", "user_name": ""},
    ]

    assert build_vehicle_summary(events, query="ab12") == [{
        "plate": "AB12CDE",
        "event_count": 2,
        "last_seen": "2026-12-01T09:00:00+00:00",
        "last_direction": "arrived",
        "last_camera": "Driveway",
        "user_name": "",
    }]


def test_anpr_search_page_is_registered_and_admin_data_is_not_embedded():
    from custom_components.akuvox_ac.http import DASHBOARD_ROUTES, STATIC_ROOT

    assert DASHBOARD_ROUTES["anpr-history"] == "anpr_history"
    page = (STATIC_ROOT / "anpr_history.html").read_text(encoding="utf-8")
    assert "/api/akuvox_ac/anpr-history/vehicles" in page
    assert "Administrator access is required" in page
    assert "textContent=value" in page


def test_anpr_webhook_persists_unassigned_plate_without_opening_gate(monkeypatch):
    stored = []

    class HistoryStore:
        async def async_add_event(self, event, event_id):
            stored.append({**event, "event_id": event_id})

    camera = {"enabled": True, "remote_ip": "192.0.2.4", "entry_id": "gate", "display_name": "Drive"}
    settings = SimpleNamespace(data={"anpr_cameras": {"drive": camera}})
    root = {
        "settings_store": settings,
        "users_store": SimpleNamespace(all=lambda: {}),
        "anpr_nonces": {"nonce": {"camera_id": "drive", "remote_ip": "192.0.2.4", "expires_at": 9_999_999_999, "nonce_count": 0}},
        "anpr_history_store": HistoryStore(),
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})
    calls = []
    monkeypatch.setattr(http_module, "hikvision_digest_fields", lambda _: {"nonce": "nonce"})
    monkeypatch.setattr(http_module, "hikvision_digest_nonce_count", lambda _: 1)
    monkeypatch.setattr(http_module, "verify_hikvision_digest", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(http_module, "parse_hikvision_notification", lambda _: {"license_plate": "AB12CDE"})
    monkeypatch.setattr(http_module, "resolve_anpr_event_direction", lambda *_: "arrived")
    monkeypatch.setattr(http_module, "_save_guest_settings", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(http_module, "async_open_gate", lambda *_args, **_kwargs: calls.append("open"))

    class Request:
        app = {"hass": hass}
        headers = {"Authorization": "Digest test"}
        remote = "192.0.2.4"
        secure = False
        method = "POST"
        content_length = 10
        rel_url = SimpleNamespace(raw_path="/api/akuvox_ac/anpr/drive")
        content = SimpleNamespace(read=lambda _: asyncio.sleep(0, result=b"payload"))

    response = asyncio.run(http_module.AkuvoxHikvisionANPR().post(Request(), "drive"))

    assert response["args"][0]["matched"] is False
    assert len(stored) == 1
    assert stored[0]["plate"] == "AB12CDE"
    assert stored[0]["result"] == "unassigned"
    assert calls == []


def test_anpr_history_search_is_admin_only_and_returns_plate_events(monkeypatch):
    events = [
        {"plate": "AB12CDE", "timestamp": "2026-12-01T09:00:00+00:00"},
        {"plate": "XY34ZZZ", "timestamp": "2026-12-01T10:00:00+00:00"},
    ]
    hass = SimpleNamespace(data={"akuvox_ac": {"anpr_history_store": SimpleNamespace(events=lambda: events)}})

    class Request:
        app = {"hass": hass}
        query = {"plate": "ab12 cde"}

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: True)
    result = asyncio.run(http_module.AkuvoxANPRHistoryEvents().get(Request()))
    assert result["args"][0]["plate"] == "AB12CDE"
    assert result["args"][0]["events"] == [events[0]]

    monkeypatch.setattr(http_module, "_request_can_manage_dashboard_access", lambda *_: False)
    denied = asyncio.run(http_module.AkuvoxANPRHistoryVehicles().get(Request()))
    assert denied["kwargs"]["status"] == 403


def test_persistent_history_store_saves_minimized_events_and_deduplicates_retry(monkeypatch):
    saved = []

    async def save(store, data):
        saved.append(data)

    monkeypatch.setattr(integration_module.Store, "async_save", save)
    store = integration_module.AkuvoxANPRHistoryStore(SimpleNamespace())

    async def record():
        first = await store.async_add_event({
            "plate": "AB12CDE", "direction": "arrived", "result": "unassigned",
            "raw_body": "must not be persisted",
        }, "body-hash")
        second = await store.async_add_event({"plate": "AB12CDE", "direction": "arrived"}, "body-hash")
        return first, second

    assert asyncio.run(record()) == (True, False)
    assert len(saved) == 1
    assert "raw_body" not in store.events()[0]

