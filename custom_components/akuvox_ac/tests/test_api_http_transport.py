"""Akuvox transport must honor HTTP and safe same-device HTTPS upgrades."""

import asyncio

from custom_components.akuvox_ac.api import AkuvoxAPI
from custom_components.akuvox_ac import api as api_module


class _Response:
    status = 200
    reason = "OK"
    headers = {}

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
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    device_calls = [
        kwargs
        for _method, url, kwargs in session.calls
        if "/new_api/" in url or url.endswith("/api/web/user/get")
    ]
    assert device_calls
    assert all(kwargs.get("auth") == ("installer", "example") for kwargs in device_calls)
    assert api.use_https is False
    assert api.port == 80


def test_health_probe_uses_only_http_without_tls_options(monkeypatch):
    session = _Session()
    api = AkuvoxAPI("intercom.local", port=443, use_https=True, session=session)

    result = asyncio.run(api.ping_info())

    assert result["ok"]
    assert session.calls
    assert all(url.startswith("http://intercom.local:80/") for _, url, _ in session.calls)
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    assert all("ssl" not in kwargs for _, _, kwargs in session.calls)


def test_health_probe_records_device_https_upgrade():
    class _UpgradeResponse(_Response):
        status = 308
        reason = "Permanent Redirect"
        headers = {
            "Location": "https://intercom.local:443/api/system/status"
        }

    class _UpgradeSession(_Session):
        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            return _UpgradeResponse()

    session = _UpgradeSession()
    api = AkuvoxAPI("intercom.local", session=session)

    info = asyncio.run(api.ping_info())

    assert info["ok"] is True
    assert api._detected == (True, 443, False)
    assert info["attempts"][0]["redirect_location"].startswith("https://intercom.local:443/")


class _RedirectResponse(_Response):
    status = 302
    reason = "Found"
    headers = {"Location": "https://intercom.local/api/user/get"}

    async def json(self, content_type=None):
        raise ValueError("redirect body is not JSON")

    async def text(self):
        return ""


class _RedirectSession(_Session):
    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return _RedirectResponse()

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return _RedirectResponse()


def test_non_upgrade_redirect_is_rejected_without_following_it():
    session = _RedirectSession()
    api = AkuvoxAPI("intercom.local", session=session)

    try:
        asyncio.run(
            api._request_attempts(
                "POST", ("/api/user/get",), {"target": "user", "action": "get"}
            )
        )
    except RuntimeError as err:
        assert "redirect" in str(err).lower()
    else:
        raise AssertionError("HTTP redirect was accepted")

    assert session.calls
    assert all(url.startswith("http://intercom.local:80/") for _, url, _ in session.calls)
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    assert not any(url.startswith("https://") for _, url, _ in session.calls)
    request = api.recent_requests(1)[0]
    assert "redirect" in request["error"].lower()
