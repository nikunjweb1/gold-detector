"""Login and Live Vault protection. Needs no third-party packages."""

import asyncio
import hashlib
import os
import sys
import tempfile
import unittest

os.environ["GD_DATA_DIR"] = tempfile.mkdtemp(prefix="gd_sec_")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from auth import SiteAuthMiddleware  # noqa: E402
from live_vault import LiveVaultEngine  # noqa: E402

PASSWORD = "correct-horse-battery"


async def _inner_app(scope, receive, send):
    if scope["type"] == "websocket":
        await send({"type": "websocket.accept"})
        return
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"private"})


def call(app, path, method="GET", kind="http", cookie="", body=b""):
    sent = []
    scope = {"type": kind, "path": path, "method": method, "scheme": "http",
             "client": ("10.0.0.1", 5000),
             "headers": [(b"cookie", cookie.encode())] if cookie else []}

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message):
        sent.append(message)

    asyncio.run(app(scope, receive, send))
    first = sent[0]
    headers = dict(first.get("headers") or [])
    return first.get("status", first["type"]), headers


def login(app, password=PASSWORD):
    return call(app, "/login", "POST", body=f"password={password}".encode())


class TestSiteLogin(unittest.TestCase):
    def setUp(self):
        self.app = SiteAuthMiddleware(_inner_app, password=PASSWORD)

    def test_blocks_without_login(self):
        self.assertEqual(call(self.app, "/")[0], 303)
        self.assertEqual(call(self.app, "/api/paper/tick")[0], 401)
        self.assertEqual(call(self.app, "/api/paper/reset", "POST")[0], 401)
        self.assertEqual(call(self.app, "/ws/bybit-paper", kind="websocket")[0], "websocket.close")
        self.assertEqual(call(self.app, "/healthz")[0], 200)

    def test_login_opens_pages_and_websocket(self):
        status, headers = login(self.app)
        self.assertEqual(status, 303)
        cookie = headers[b"set-cookie"].decode().split(";")[0]
        self.assertEqual(call(self.app, "/api/paper/tick", cookie=cookie)[0], 200)
        self.assertEqual(call(self.app, "/ws/bybit-paper", kind="websocket", cookie=cookie)[0], "websocket.accept")

    def test_forged_cookie_is_refused(self):
        for value in ("9999999999.deadbeef", "abc", "9999999999.é", ""):
            self.assertEqual(call(self.app, "/api/x", cookie=f"gd_session={value}")[0], 401)

    def test_lockout_after_wrong_passwords(self):
        for _ in range(5):
            self.assertEqual(login(self.app, "wrong")[0], 401)
        self.assertEqual(login(self.app)[0], 429)

    def test_locked_when_no_password_configured(self):
        app = SiteAuthMiddleware(_inner_app, password="")
        self.assertEqual(call(app, "/")[0], 503)
        self.assertEqual(call(app, "/ws/bybit-paper", kind="websocket")[0], "websocket.close")


class TestVaultPin(unittest.TestCase):
    def setUp(self):
        os.environ["GD_DATA_DIR"] = tempfile.mkdtemp(prefix="gd_sec_")
        self.vault = LiveVaultEngine()
        self.vault.data["pin_hash"] = hashlib.sha256(b"1234").hexdigest()  # old format
        self.vault.data["keys"] = {"delta_api_key": "d", "bybit_api_key": "b"}
        self.vault.data["options_live_enabled"] = False

    def test_default_pin_cannot_enable_live_trading(self):
        with self.assertRaises(ValueError):
            self.vault.set_live_toggles("1234", True, None)
        with self.assertRaises(ValueError):
            self.vault.update_keys("1234", {"delta_api_key": "x"})

    def test_old_hash_is_upgraded_and_new_pin_works(self):
        self.vault.update_keys("1234", {"new_pin": "834512"})
        self.assertTrue(self.vault.data["pin_hash"].startswith("pbkdf2$"))
        self.assertTrue(self.vault.set_live_toggles("834512", True, None)["options_live_enabled"])

    def test_pin_lockout_but_kill_switch_still_works(self):
        for _ in range(5):
            self.assertFalse(self.vault.verify_pin("0000"))
        self.assertFalse(self.vault.verify_pin("1234"))
        self.assertFalse(self.vault.emergency_kill()["options_live_enabled"])


if __name__ == "__main__":
    unittest.main()
