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


def test_user_api_never_sends_credentials_over_http(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    class _HttpOnlySession(_Session):
        def get(self, url, **kwargs):
            if url.startswith("https://"):
                raise RuntimeError("no HTTPS listener")
            return super().get(url, **kwargs)

    session = _HttpOnlySession()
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
        url.startswith(("http://intercom.local:80/", "https://intercom.local:443/"))
        for _, url, _ in session.calls
    )
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    assert all(kwargs.get("auth") is None for _, _, kwargs in session.calls)
    assert not any(url.endswith("/api/web/user/get") for _, url, _ in session.calls)
    assert api.use_https is False
    assert api.port == 80


def test_health_probe_detects_https_without_sending_credentials(monkeypatch):
    session = _Session()
    api = AkuvoxAPI("intercom.local", port=443, use_https=True, session=session)

    result = asyncio.run(api.ping_info())

    assert result["ok"]
    assert session.calls
    assert any(url.startswith("http://intercom.local:80/") for _, url, _ in session.calls)
    assert any(url.startswith("https://intercom.local:443/") for _, url, _ in session.calls)
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    assert all(kwargs.get("auth") is None for _, _, kwargs in session.calls)
    assert all("ssl" not in kwargs for _, url, kwargs in session.calls if url.startswith("http://"))
    assert all(kwargs.get("ssl") is False for _, url, kwargs in session.calls if url.startswith("https://"))
    assert api._detected == (True, 443, False)


def test_ping_probe_prefers_https_when_http_requires_auth_without_redirect(monkeypatch):
    class _AuthRequiredResponse(_Response):
        status = 401
        reason = "Unauthorized"

    class _AuthRequiredSession(_Session):
        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            return _AuthRequiredResponse()

    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: object())
    session = _AuthRequiredSession()
    api = AkuvoxAPI("intercom.local", username="installer", password="example", session=session)

    info = asyncio.run(api.ping_info())

    assert info["ok"] is True
    assert api._detected == (True, 443, False)
    assert (api.use_https, api.port, api.verify_ssl, api.scheme) == (
        True,
        443,
        False,
        "https",
    )
    assert all(kwargs.get("auth") is None for _, _, kwargs in session.calls)
    assert any(url.startswith("https://intercom.local:443/") for _, url, _ in session.calls)
    assert not any(kwargs.get("ssl") is False for _, url, kwargs in session.calls if url.startswith("http://"))


def test_https_api_request_honors_explicit_certificate_verification():
    session = _Session()
    api = AkuvoxAPI("intercom.local", verify_ssl=True, session=session)

    asyncio.run(api._request_json("GET", "https://intercom.local:443/api/"))

    assert session.calls[-1][2].get("ssl") is not False


def test_https_detection_preserves_explicit_certificate_verification():
    session = _Session()
    api = AkuvoxAPI("intercom.local", verify_ssl=True, session=session)

    asyncio.run(api._ensure_detected())

    assert api._detected == (True, 443, True)
    https_calls = [call for call in session.calls if call[1].startswith("https://")]
    assert https_calls
    assert all(call[2].get("ssl") is not False for call in https_calls)


def test_https_upgrade_honors_explicit_certificate_verification():
    class _UpgradeResponse(_Response):
        status = 308
        headers = {"Location": "https://intercom.local:443/api/"}

    class _UpgradeSession(_Session):
        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            if url.startswith("http://"):
                return _UpgradeResponse()
            return _Response()

    session = _UpgradeSession()
    api = AkuvoxAPI("intercom.local", verify_ssl=True, session=session)

    asyncio.run(api._request_json("GET", "http://intercom.local:80/api/"))

    https_calls = [call for call in session.calls if call[1].startswith("https://")]
    assert len(https_calls) == 1
    assert https_calls[0][2]["ssl"] is True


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
    assert (api.use_https, api.port, api.verify_ssl, api.scheme) == (
        True,
        443,
        False,
        "https",
    )
    assert info["attempts"][0]["redirect_location"].startswith("https://intercom.local:443/")


def test_detection_probes_https_without_auth_when_http_requires_login(monkeypatch):
    class _HttpsOnlySession(_Session):
        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            if url.startswith("http://"):
                return _Response401()
            return _Response401()

    class _Response401(_Response):
        status = 401
        reason = "Unauthorized"

    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: object())
    session = _HttpsOnlySession()
    api = AkuvoxAPI("intercom.local", username="installer", password="example", session=session)

    asyncio.run(api._ensure_detected())

    assert api._detected == (True, 443, False)
    assert (api.use_https, api.port, api.verify_ssl, api.scheme) == (
        True,
        443,
        False,
        "https",
    )
    assert all(kwargs.get("auth") is None for _, _, kwargs in session.calls)
    https_calls = [call for call in session.calls if call[1].startswith("https://")]
    assert https_calls
    assert all(call[2]["ssl"] is False for call in https_calls)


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
    assert all(
        url.startswith(("http://intercom.local:80/", "https://intercom.local:443/"))
        for _, url, _ in session.calls
    )
    assert all(kwargs.get("allow_redirects") is False for _, _, kwargs in session.calls)
    assert not any(
        url.startswith("https://intercom.local:443/api/user/get")
        for _, url, _ in session.calls
    )
    assert not any("attacker" in url for _, url, _ in session.calls)
    request = api.recent_requests(1)[0]
    assert "redirect" in request["error"].lower()
