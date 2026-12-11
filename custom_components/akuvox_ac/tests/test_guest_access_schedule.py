from datetime import datetime, timezone
from types import SimpleNamespace
import asyncio

from custom_components.akuvox_ac import http as http_module
from custom_components.akuvox_ac.guest_access import hash_guest_secret, next_access_schedule_start


def test_next_weekly_access_start_returns_today_schedule_opening():
    now = datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc)  # Wednesday
    profile = {"schedule_name": "Site hours"}
    schedules = {"Site hours": {"days": ["wed"], "start": "09:00", "end": "17:00"}}

    assert next_access_schedule_start(profile, schedules, now) == datetime(
        2026, 12, 9, 9, 0, tzinfo=timezone.utc
    )


def test_next_weekly_access_start_rolls_forward_to_the_next_allowed_day():
    now = datetime(2026, 12, 9, 17, 1, tzinfo=timezone.utc)  # Wednesday after close
    profile = {"schedule_name": "Site hours"}
    schedules = {"Site hours": {"days": ["wed"], "start": "09:00", "end": "17:00"}}

    assert next_access_schedule_start(profile, schedules, now) == datetime(
        2026, 12, 16, 9, 0, tzinfo=timezone.utc
    )


def test_next_access_start_honors_delayed_user_start_date_for_always_access():
    now = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    profile = {"schedule_name": "24/7 Access", "access_start": "2026-12-09"}

    assert next_access_schedule_start(profile, {}, now) == datetime(
        2026, 12, 9, 0, 0, tzinfo=timezone.utc
    )


def test_guest_access_window_blocks_outside_hours_then_opens_at_schedule_start(monkeypatch):
    now = datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc)
    profile = {"status": "active", "schedule_name": "Site hours"}
    root = {
        "schedules_store": SimpleNamespace(all=lambda: {
            "Site hours": {"days": ["wed"], "start": "09:00", "end": "17:00"}
        })
    }
    monkeypatch.setattr(http_module.dt_util, "now", lambda: now)

    window = http_module._guest_access_window(profile, root)
    assert window == {"active": False, "next_access_at": "2026-12-09T09:00:00+00:00"}

    monkeypatch.setattr(http_module.dt_util, "now", lambda: datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc))
    assert http_module._guest_access_window(profile, root)["active"] is True


def test_early_guest_session_lasts_until_after_next_access_window():
    now = datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc).timestamp()
    window = {"active": False, "next_access_at": "2026-12-12T09:00:00+00:00"}

    assert http_module._guest_session_ttl(window, now) == 3 * 24 * 60 * 60 + 3600


def test_guest_action_is_rejected_outside_assigned_schedule(monkeypatch):
    now = datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc)
    profile = {"name": "Debs", "status": "active", "schedule_name": "Site hours"}
    users = SimpleNamespace(get=lambda *_args, **_kwargs: profile)
    device_id = hash_guest_secret("D" * 43)
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {"enabled": True, "actions": ["gate_open"], "devices": {device_id: {"approved": True}}}},
        "guest_actions": {"gate_open": {"action": "gate_open", "mode": "service", "service": "switch.turn_on", "entity_id": "switch.gate", "entry_id": "gate-entry"}},
    })
    session_secret = "guest-session-secret"
    root = {
        "settings_store": settings,
        "users_store": users,
        "schedules_store": SimpleNamespace(all=lambda: {
            "Site hours": {"days": ["wed"], "start": "09:00", "end": "17:00"}
        }),
        "guest_sessions": {hash_guest_secret(session_secret): {
            "user_id": "HA001", "device_id": device_id, "actions": ["gate_open"], "expires_at": 4_000_000_000, "last_actions": []
        }},
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})
    executed = []

    class Response:
        def __init__(self, payload, status=200):
            self.payload, self.status = payload, status

    class Request:
        app = {"hass": hass}
        secure = True
        scheme = "https"
        host = "ha.example.test"
        content_type = "application/json"
        headers = {"Origin": "https://ha.example.test"}
        cookies = {"akuvox_guest_session": session_secret}

        async def json(self):
            return {"action": "gate_open"}

        def get(self, key, default=None):
            return default

    async def execute(*_args, **kwargs):
        executed.append(kwargs)

    monkeypatch.setattr(http_module.dt_util, "now", lambda: now)
    monkeypatch.setattr(http_module.web, "json_response", lambda payload, status=200, **_kwargs: Response(payload, status))
    monkeypatch.setattr(http_module, "_execute_configured_guest_action", execute)
    response = asyncio.run(http_module.AkuvoxGuestAction().post(Request()))

    assert response.status == 403
    assert executed == []


def test_guest_page_open_is_logged_without_notifications():
    calls = []

    class Coordinator:
        device_name = "Gate"

        async def async_handle_manual_event(self, event):
            calls.append(dict(event))

    root = {"gate-entry": {"coordinator": Coordinator(), "device_name": "Gate"}}
    settings = SimpleNamespace(data={
        "guest_actions": {"gate_open": {
            "action": "gate_open", "mode": "akuvox", "entry_id": "gate-entry", "relay": "1"
        }}
    })
    hass = SimpleNamespace(data={"akuvox_ac": {"access_history": http_module.AccessHistory()}})
    asyncio.run(http_module._record_guest_page_view(
        hass, root, settings, {"gate_open"}, "HA001", "Debs", early=True
    ))

    assert calls[0]["Event"] == "Debs - Guest page opened early"
    assert calls[0]["_skip_notifications"] is True
    assert calls[0]["Result"] == "Guest Page Opened"


def test_guest_page_event_title_uses_guest_name_in_dashboard_and_history():
    from pathlib import Path

    static_root = Path(http_module.STATIC_ROOT)
    for filename in ("index.html", "index-mob.html", "event_history.html", "event_history-mob.html"):
        html = (static_root / filename).read_text(encoding="utf-8")
        assert "guest link" in html
        assert "Guest page opened" in html


def test_guest_session_shows_early_countdown_then_returns_controls_at_open(monkeypatch):
    now = datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc)
    user_hash, secret = "U" * 43, "S" * 43
    device_secret = "D" * 43
    device_id = hash_guest_secret(device_secret)
    guest_events = []

    class Coordinator:
        device_name = "Gate"

        async def async_handle_manual_event(self, event):
            guest_events.append(dict(event))

    profile = {"name": "Debs", "status": "active", "schedule_name": "Site hours"}
    users = SimpleNamespace(get=lambda *_args, **_kwargs: profile)
    settings = SimpleNamespace(data={
        "guest_users": {"HA001": {
            "enabled": True,
            "user_hash": hash_guest_secret(user_hash),
            "secret_hash": hash_guest_secret(secret),
            "actions": ["gate_open"],
            "devices": {device_id: {"approved": True, "label": "Android browser"}},
        }},
        "guest_actions": {"gate_open": {
            "action": "gate_open", "mode": "akuvox", "entry_id": "gate-entry", "relay": "1"
        }},
        "guest_ip_lockouts": {},
    }, async_save=lambda: asyncio.sleep(0))
    root = {
        "settings_store": settings,
        "users_store": users,
        "schedules_store": SimpleNamespace(all=lambda: {
            "Site hours": {"days": ["wed"], "start": "09:00", "end": "17:00"}
        }),
        "access_history": http_module.AccessHistory(),
        "gate-entry": {"coordinator": Coordinator(), "device_name": "Gate"},
    }
    hass = SimpleNamespace(data={"akuvox_ac": root})

    class Response:
        def __init__(self, payload, status=200):
            self.payload, self.status, self.headers = payload, status, {}

        def set_cookie(self, _name, value, **_kwargs):
            self.cookie_value = value

    class PostRequest:
        app = {"hass": hass}
        secure = True
        remote = "192.0.2.90"

        async def json(self):
            return {"user_hash": user_hash, "secret": secret, "device_id": device_secret}

    monkeypatch.setattr(http_module.dt_util, "now", lambda: now)
    monkeypatch.setattr(http_module.web, "json_response", lambda payload, status=200, **_kwargs: Response(payload, status))
    response = asyncio.run(http_module.AkuvoxGuestSession().post(PostRequest()))

    assert response.status == 200
    assert response.payload["actions"] == []
    assert response.payload["access_window"] == {
        "active": False,
        "next_access_at": "2026-12-09T09:00:00+00:00",
    }
    assert guest_events[0]["Event"] == "Debs - Guest page opened early"
    class GetRequest:
        app = {"hass": hass}
        secure = True
        cookies = {"akuvox_guest_session": response.cookie_value}

    monkeypatch.setattr(http_module.dt_util, "now", lambda: datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc))
    refreshed = asyncio.run(http_module.AkuvoxGuestSession().get(GetRequest()))
    assert refreshed.payload["access_window"]["active"] is True
    assert [item["id"] for item in refreshed.payload["actions"]] == ["gate_open"]
