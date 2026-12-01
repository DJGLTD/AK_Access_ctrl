"""Regression tests for the Akuvox web-session API transport."""

import asyncio
import base64

from custom_components.akuvox_ac import api as api_module
from custom_components.akuvox_ac.api import AkuvoxAPI


class _Response:
    def __init__(self, status=200, body=None, headers=None):
        self.status = status
        self.reason = "OK" if status == 200 else "Redirect"
        self.body = body or {}
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def json(self, content_type=None):
        return self.body

    async def text(self):
        return ""

    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status}")


class _AkuvoxSession:
    def __init__(self):
        self.calls = []

    @staticmethod
    def _https_location(url):
        return url.replace("http://", "https://").replace(":80/", ":443/")

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        if url.startswith("http://"):
            return _Response(
                308,
                headers={"Location": self._https_location(url)},
            )
        if url.endswith("/api/web/login/set"):
            return _Response(200, {"retcode": 0, "data": {"encrypt": "challenge"}})
        return _Response(200, {"retcode": 0, "data": {"item": []}})

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        if url.startswith("http://"):
            return _Response(
                308,
                headers={"Location": self._https_location(url)},
            )
        if url.endswith("/api/web/login/set"):
            return _Response(200, {"retcode": 0, "data": {"encrypt": "challenge"}})
        if url.endswith("/api/web/login/login"):
            return _Response(200, {"retcode": 0, "data": {"token": "unit-token"}})
        if url.endswith("/api/web/filetool/import?destFile=Face&index="):
            return _Response(
                200,
                {"retcode": 0, "data": {"path": "/mnt/Face/HA001.jpg"}},
            )
        if url.endswith("/api/web/user/get"):
            return _Response(
                200,
                {"retcode": 0, "data": {"item": [{"ID": "1"}], "num": 1}},
            )
        return _Response(200, {"retcode": 0, "data": {"item": []}})


def test_api_uses_device_web_login_and_same_host_https_upgrade(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: ("admin", "test-password"))
    session = _AkuvoxSession()
    api = AkuvoxAPI(
        "intercom.local",
        username="admin",
        password="test-password",
        session=session,
    )

    result = asyncio.run(
        api._request_attempts(
            "POST",
            ("/api/user/get",),
            {"target": "user", "action": "get"},
        )
    )

    assert result["data"]["item"] == [{"ID": "1"}]
    challenge_call = next(
        call
        for call in session.calls
        if call[1].startswith("https://")
        and call[1].endswith("/api/web/login/set")
    )
    login_call = next(
        call
        for call in session.calls
        if call[1].startswith("https://")
        and call[1].endswith("/api/web/login/login")
    )
    assert not any(
        call[1].startswith("http://") and call[1].endswith("/api/web/login/login")
        for call in session.calls
    )
    api_call = next(
        call for call in session.calls if call[1].endswith("/api/web/user/get")
    )

    assert challenge_call[0] == "POST"
    assert login_call[0] == "POST"
    assert challenge_call[2]["ssl"] is False
    assert challenge_call[2]["headers"]["Origin"] == "https://intercom.local"
    assert login_call[2]["json"]["data"]["password"] == base64.b64encode(
        b"challengetest-password"
    ).decode("ascii")
    assert api_call[2]["headers"]["Cookie"] == "token=unit-token"
    assert api_call[2].get("auth") is None
    assert api_call[2]["ssl"] is False
    assert all(call[2].get("allow_redirects") is False for call in session.calls)


def test_https_upgrade_rejects_a_redirect_to_another_host():
    class _ExternalRedirectSession:
        def get(self, url, **kwargs):
            return _Response(308, headers={"Location": "https://attacker.invalid/api/"})

    api = AkuvoxAPI("intercom.local", session=_ExternalRedirectSession())

    try:
        asyncio.run(api._request_json("GET", "http://intercom.local:80/api/"))
    except RuntimeError as err:
        assert "same-device" in str(err)
    else:
        raise AssertionError("The client followed a redirect to another host")


def test_http_only_device_never_receives_web_login_credentials(monkeypatch):
    class _HttpOnlySession(_AkuvoxSession):
        def get(self, url, **kwargs):
            self.calls.append(("GET", url, kwargs))
            if url.startswith("https://"):
                raise RuntimeError("no HTTPS listener")
            return _Response(200, {"retcode": 0, "data": {"item": []}})

        def post(self, url, **kwargs):
            self.calls.append(("POST", url, kwargs))
            return _Response(200, {"retcode": 0, "data": {"encrypt": "challenge"}})

    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: ("admin", "test-password"))
    session = _HttpOnlySession()
    api = AkuvoxAPI(
        "intercom.local",
        username="admin",
        password="test-password",
        session=session,
    )

    try:
        asyncio.run(
            api._request_attempts(
                "POST",
                ("/api/user/get",),
                {"target": "user", "action": "get"},
            )
        )
    except RuntimeError as err:
        assert "unencrypted HTTP" in str(err)
    else:
        raise AssertionError("The client sent credentials to an HTTP-only device")

    assert session.calls
    assert all(kwargs.get("auth") is None for _, _, kwargs in session.calls)
    assert not any("/api/web/login/login" in url for _, url, _ in session.calls)


def test_face_upload_uses_https_session_after_device_upgrade(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: ("admin", "test-password"))
    session = _AkuvoxSession()
    api = AkuvoxAPI(
        "intercom.local",
        username="admin",
        password="test-password",
        session=session,
    )

    result = asyncio.run(api.face_upload(b"synthetic-image", filename="HA001.jpg"))

    assert result["path"] == "/mnt/Face/HA001.jpg"
    login_posts = [
        call for call in session.calls if call[1].endswith("/api/web/login/login")
    ]
    upload_posts = [
        call for call in session.calls if "/filetool/import" in call[1]
    ]
    assert len(login_posts) == 1
    assert login_posts[0][1].startswith("https://")
    assert len(upload_posts) == 1
    assert upload_posts[0][1].startswith("https://")
    assert upload_posts[0][2]["headers"]["Cookie"] == "token=unit-token"
    assert upload_posts[0][2]["auth"] is None


def test_face_upload_honors_explicit_certificate_verification(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: ("admin", "test-password"))
    session = _AkuvoxSession()
    api = AkuvoxAPI(
        "intercom.local",
        username="admin",
        password="test-password",
        verify_ssl=True,
        session=session,
    )

    asyncio.run(api.face_upload(b"synthetic-image", filename="HA001.jpg"))

    https_calls = [call for call in session.calls if call[1].startswith("https://")]
    assert https_calls
    assert all(kwargs["ssl"] is True for _, _, kwargs in https_calls)


def test_state_changing_api_actions_share_authenticated_https_transport(monkeypatch):
    monkeypatch.setattr(api_module, "BasicAuth", lambda *_args: ("admin", "test-password"))
    session = _AkuvoxSession()
    api = AkuvoxAPI(
        "intercom.local",
        username="admin",
        password="test-password",
        session=session,
    )
    actions = [
        ("user", "add"),
        ("user", "set"),
        ("user", "del"),
        ("contact", "add"),
        ("contact", "del"),
        ("group", "add"),
        ("group", "del"),
        ("schedule", "add"),
        ("schedule", "set"),
        ("schedule", "del"),
        ("relay", "open"),
        ("system", "reboot"),
        ("config", "set"),
    ]

    async def _exercise_actions():
        for target, action in actions:
            result = await api._request_attempts(
                "POST",
                ("/api/",),
                {"target": target, "action": action, "data": {"item": []}},
            )
            assert result["retcode"] == 0

    asyncio.run(_exercise_actions())

    action_calls = [
        call
        for call in session.calls
        if any(call[1].endswith(f"/api/web/{target}/{action}") for target, action in actions)
    ]
    assert len(action_calls) == len(actions)
    assert all(method == "POST" for method, _, _ in action_calls)
    assert all(url.startswith("https://") for _, url, _ in action_calls)
    assert all(kwargs["headers"]["Cookie"] == "token=unit-token" for _, _, kwargs in action_calls)
    assert all(kwargs["auth"] is None for _, _, kwargs in action_calls)
