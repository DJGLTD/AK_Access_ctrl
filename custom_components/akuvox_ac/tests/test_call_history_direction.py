import asyncio
import datetime as dt
from pathlib import Path
from types import SimpleNamespace

from custom_components.akuvox_ac.ha_test_stubs import ensure_homeassistant_stubs

ensure_homeassistant_stubs()

from custom_components.akuvox_ac.access_history import AccessHistory  # noqa: E402
from custom_components.akuvox_ac.const import DOMAIN  # noqa: E402
from custom_components.akuvox_ac import coordinator as coordinator_module  # noqa: E402
from custom_components.akuvox_ac.coordinator import AkuvoxCoordinator  # noqa: E402


class _CallLogApi:
    def __init__(self, items):
        self.items = items

    async def call_log(self):
        return list(self.items)


def test_refresh_publishes_call_direction_and_remote_contact(monkeypatch):
    now = dt.datetime.now().replace(microsecond=0)
    call_items = [
        {
            "ID": "call-dialed",
            "Type": "Dialed",
            "Date": now.strftime("%Y-%m-%d"),
            "Time": now.strftime("%H:%M:%S"),
            "LocalIdentity": "intercom-account",
            "Name": "Desk Phones",
            "Number": "835@example.invalid",
        },
        {
            "ID": "call-received",
            "Type": "Received",
            "Date": now.strftime("%Y-%m-%d"),
            "Time": now.strftime("%H:%M:%S"),
            "LocalIdentity": "intercom-account",
            "Name": "Desk Phones",
            "Number": "835@example.invalid",
        },
    ]
    history = AccessHistory()
    hass = SimpleNamespace(data={DOMAIN: {"access_history": history}})
    coord = object.__new__(AkuvoxCoordinator)
    coord.api = _CallLogApi(call_items)
    coord.hass = hass
    coord.health = {"device_type": "Intercom"}
    coord.entry_id = "intercom-1"
    coord.device_name = "Gate"
    coord._call_log_refresh_at = 0.0
    coord._event_timestamp_to_epoch = lambda _value: now.timestamp()
    monkeypatch.setattr(coordinator_module, "access_history_retention_cutoff", lambda _root: None)
    monkeypatch.setattr(coordinator_module, "schedule_access_history_persist", lambda *_args: None)

    asyncio.run(coord._publish_call_log_history())

    events = history.snapshot()
    assert {event["CallDirection"] for event in events} == {"dialed", "received"}
    assert all(event["_category"] == "call" for event in events)
    assert all(event["Name"] == "Desk Phones" for event in events)
    assert all(event["_device"] == "Gate" for event in events)


def test_call_direction_labels_are_used_in_desktop_and_mobile_views():
    www = Path(__file__).resolve().parents[1] / "www"
    for filename in ("index.html", "index-mob.html", "event_history.html", "event_history-mob.html"):
        page = (www / filename).read_text(encoding="utf-8")
        assert "Outgoing call" in page
        assert "Incoming call" in page
        assert "Missed call" in page
        assert "Intercom call" in page
