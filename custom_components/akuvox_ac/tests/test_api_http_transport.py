"""Akuvox's local API must use its working HTTP listener on port 80."""

import asyncio

from custom_components.akuvox_ac.api import AkuvoxAPI
from custom_components.akuvox_ac import api as api_module


class _Response:
    status = 200
    reason = "OK"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def json(self, content_type=None):
        return {"retcode": 0, "data": {"item": []}}

    def raise_for_status(self):
        return None


class _Session:
    def __init__(self):
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return _Response()

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return _Response()

    def head(self, url, **kwargs):
        self.calls.append(("HEAD", url, kwargs))
        return _Response()


def test_user_api_uses_http_port_80_even_with_legacy_https_configuration(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    session = _Session()
    api = AkuvoxAPI(
        "intercom.local",
        port=443,
        username="installer",
        password="example",
        use_https=True,
        session=session,
    )

    asyncio.run(api.user_list())

    assert session.calls
    assert all(
        url.startswith("http://intercom.local:80/")
        for _method, url, _kwargs in session.calls
    )
    assert all(kwargs.get("auth") == ("installer", "example") for _, _, kwargs in session.calls)
    assert api.use_https is False
    assert api.port == 80


def test_health_probe_uses_only_http_without_tls_options(monkeypatch):
    session = _Session()
    api = AkuvoxAPI("intercom.local", port=443, use_https=True, session=session)

    result = asyncio.run(api.ping_info())

    assert result["ok"]
    assert session.calls
    assert all(url.startswith("http://intercom.local:80/") for _, url, _ in session.calls)
    assert all("ssl" not in kwargs for _, _, kwargs in session.calls)
