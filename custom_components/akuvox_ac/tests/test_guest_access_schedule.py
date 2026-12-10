from datetime import datetime, timezone
from types import SimpleNamespace

from custom_components.akuvox_ac import http as http_module
from custom_components.akuvox_ac.guest_access import next_access_schedule_start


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
