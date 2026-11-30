import asyncio
import base64

from custom_components.akuvox_ac.api import AkuvoxAPI
from custom_components.akuvox_ac import api as api_module


class _Response:
    status = 500
    reason = "unavailable"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


class _Session:
    def __init__(self):
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return _Response()


def test_akuvox_client_forces_http_and_ignores_legacy_tls_arguments(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    default_api = AkuvoxAPI("intercom.local", username="installer", password="secret")
    strict_api = AkuvoxAPI("trusted.local", verify_ssl=True)
    explicit_api = AkuvoxAPI(
        "intercom.local", use_https=False, verify_ssl=False
    )

    assert default_api.use_https is False
    assert default_api.verify_ssl is True
    assert strict_api.verify_ssl is True
    assert explicit_api.use_https is False
    assert explicit_api.verify_ssl is True


def test_akuvox_probe_uses_http_with_credentials_by_default(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    session = _Session()
    api = AkuvoxAPI(
        "intercom.local", username="installer", password="secret", session=session
    )

    asyncio.run(api._ensure_detected())

    http_calls = [(url, kwargs) for url, kwargs in session.calls if url.startswith("http://")]
    assert http_calls
    assert all(kwargs.get("auth") == ("installer", "secret") for _url, kwargs in http_calls)
    assert all(not url.startswith("https://") for url, _kwargs in session.calls)


def test_akuvox_http_credentials_cannot_be_disabled_by_legacy_setting(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    session = _Session()
    api = AkuvoxAPI(
        "intercom.local",
        username="installer",
        password="secret",
        allow_insecure_http=False,
        session=session,
    )

    asyncio.run(api._ensure_detected())

    http_calls = [(url, kwargs) for url, kwargs in session.calls if url.startswith("http://")]
    assert http_calls
    assert all(kwargs.get("auth") == ("installer", "secret") for _url, kwargs in http_calls)
    assert all(not url.startswith("https://") for url, _kwargs in session.calls)


def test_standard_api_requests_use_http_with_auth_even_for_legacy_tls_config(monkeypatch):
    class Response:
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

    class Session:
        def __init__(self):
            self.calls = []

        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            return Response()

        def post(self, url, **kwargs):
            self.calls.append(("POST", url, kwargs))
            return Response()

    monkeypatch.setattr(api_module, "BasicAuth", lambda username, password: (username, password))
    session = Session()
    api = AkuvoxAPI(
        "intercom.local",
        port=443,
        username="installer",
        password="secret",
        use_https=True,
        allow_insecure_http=False,
        session=session,
    )

    asyncio.run(api.user_list())

    assert session.calls
    assert all(url.startswith("http://intercom.local:80/") for _method, url, _kwargs in session.calls)
    assert all(kwargs.get("auth") == ("installer", "secret") for _method, _url, kwargs in session.calls)


def test_web_login_matches_current_akuvox_web_ui_protocol(monkeypatch):
    class _Response:
        status = 200
        reason = "OK"
        headers = {}

        def __init__(self, payload):
            self.payload = payload

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def json(self, content_type=None):
            return self.payload

        def raise_for_status(self):
            return None

    calls = []
    challenge = "unit-test-challenge"

    class _Session:
        def get(self, url, **kwargs):
            calls.append(("GET", url, kwargs))
            return _Response({"data": {"encrypt": challenge}})

        def post(self, url, **kwargs):
            calls.append(("POST", url, kwargs))
            return _Response({"data": {"token": "unit-test-token"}})

    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: None)
    api = AkuvoxAPI(
        "intercom.local",
        username="installer",
        password="test-password",
        session=_Session(),
    )

    cookie = asyncio.run(
        api._web_login_cookie(use_https=True, port=443, verify=False)
    )

    assert cookie == "token=unit-test-token"
    assert calls[0][0:2] == ("GET", "http://intercom.local:80/api/web/login/set")
    assert calls[1][0:2] == ("POST", "http://intercom.local:80/api/web/login/login")
    submitted = calls[1][2]["json"]["data"]["password"]
    expected = base64.b64encode(
        f"{challenge}test-password".encode("utf-8")
    ).decode("ascii")
    assert submitted == expected
