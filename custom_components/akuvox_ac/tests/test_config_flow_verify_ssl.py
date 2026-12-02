"""The certificate-verification choice must be available and default off."""

import asyncio
from types import SimpleNamespace
import sys
import types

import homeassistant


def test_options_flow_exposes_verify_ssl_and_keeps_default_off(monkeypatch):
    config_entries = types.ModuleType("homeassistant.config_entries")

    class _ConfigFlow:
        def __init_subclass__(cls, **kwargs):
            super().__init_subclass__()

    class _OptionsFlow:
        def async_show_form(self, **kwargs):
            return kwargs

        def async_create_entry(self, **kwargs):
            return kwargs

    config_entries.ConfigFlow = _ConfigFlow
    config_entries.OptionsFlow = _OptionsFlow
    config_entries.ConfigEntry = object
    monkeypatch.setitem(sys.modules, "homeassistant.config_entries", config_entries)
    monkeypatch.setattr(homeassistant, "config_entries", config_entries, raising=False)

    data_entry_flow = types.ModuleType("homeassistant.data_entry_flow")
    data_entry_flow.FlowResult = dict
    monkeypatch.setitem(sys.modules, "homeassistant.data_entry_flow", data_entry_flow)
    monkeypatch.setattr(homeassistant, "data_entry_flow", data_entry_flow, raising=False)

    from custom_components.akuvox_ac.config_flow import AkuvoxOptionsFlow

    flow = AkuvoxOptionsFlow(SimpleNamespace(data={}, options={}))
    flow.hass = None
    result = asyncio.run(flow.async_step_init())
    schema = result["data_schema"]

    defaults = schema({"device_groups": "Default"})
    verified = schema({"device_groups": "Default", "verify_ssl": True})

    assert defaults["verify_ssl"] is False
    assert verified["verify_ssl"] is True
