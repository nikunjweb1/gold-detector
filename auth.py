"""
Site-wide password login (pure ASGI, covers HTTP and WebSocket).

The password comes from the GD_PASSWORD environment variable. Without it the
site stays locked: every request except /healthz is refused.
"""

import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from typing import Dict, List, Optional
from urllib.parse import parse_qs

COOKIE_NAME = "gd_session"
SESSION_SECONDS = 7 * 24 * 3600
MAX_FAILURES = 5
LOCKOUT_SECONDS = 15 * 60
MAX_FORM_BYTES = 4096


class Lockout:
    """Blocks a key after too many wrong attempts within a time window."""

    def __init__(self, max_failures: int = MAX_FAILURES, window: int = LOCKOUT_SECONDS) -> None:
        self.max_failures = max_failures
        self.window = window
        self._failures: Dict[str, List[float]] = {}
        self._lock = threading.Lock()

    def _recent(self, key: str) -> List[float]:
        cutoff = time.time() - self.window
        recent = [t for t in self._failures.get(key, []) if t > cutoff]
        if recent:
            self._failures[key] = recent
        else:
            self._failures.pop(key, None)
        return recent

    def is_locked(self, key: str) -> bool:
        with self._lock:
            return len(self._recent(key)) >= self.max_failures

    def fail(self, key: str) -> None:
        with self._lock:
            self._recent(key)
            self._failures.setdefault(key, []).append(time.time())

    def clear(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)


LOGIN_PAGE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Gold Detector - Login</title>
<style>
body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;
background:#0b0f17;color:#e6edf3;font-family:-apple-system,"Segoe UI",Roboto,sans-serif}
form{background:#131a26;border:1px solid #243044;border-radius:12px;padding:28px;width:290px}
input,button{width:100%;box-sizing:border-box;padding:10px;border-radius:8px;font-size:14px;margin-top:10px}
input{background:#0c121c;color:#e6edf3;border:1px solid #243044}
button{background:#3b82f6;color:#fff;border:0;font-weight:600;cursor:pointer}
p{color:#fca5a5;font-size:13px;margin:10px 0 0}
</style></head><body>
<form method="post" action="/login">
<strong>Gold Detector</strong>
<input type="password" name="password" placeholder="Site password" autocomplete="current-password" required autofocus>
<button type="submit">Log in</button>
__MESSAGE__
</form></body></html>
"""


class SiteAuthMiddleware:
    def __init__(self, app, password: Optional[str] = None) -> None:
        self.app = app
        self.password = os.environ.get("GD_PASSWORD", "") if password is None else password
        # Random per process: a restart or password change logs everyone out.
        self._secret = secrets.token_bytes(32)
        self._lockout = Lockout()

    # ---------- session token ----------
    def _sign(self, expiry: str) -> str:
        return hmac.new(self._secret, expiry.encode("ascii"), hashlib.sha256).hexdigest()

    def _new_token(self) -> str:
        expiry = str(int(time.time()) + SESSION_SECONDS)
        return f"{expiry}.{self._sign(expiry)}"

    def _is_valid(self, token: str) -> bool:
        expiry, _, signature = token.partition(".")
        if not (expiry.isascii() and expiry.isdigit() and signature.isascii()):
            return False
        return hmac.compare_digest(signature, self._sign(expiry)) and int(expiry) > time.time()

    def _is_authenticated(self, scope) -> bool:
        for name, value in scope.get("headers") or []:
            if name != b"cookie":
                continue
            for part in value.decode("latin-1").split(";"):
                key, _, token = part.strip().partition("=")
                if key == COOKIE_NAME and self._is_valid(token):
                    return True
        return False

    # ---------- responses ----------
    @staticmethod
    async def _respond(send, status: int, body: str, content_type: str, extra=()) -> None:
        data = body.encode("utf-8")
        headers = [
            (b"content-type", content_type.encode("ascii")),
            (b"content-length", str(len(data)).encode("ascii")),
            (b"cache-control", b"no-store"),
        ]
        headers.extend(extra)
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": data})

    async def _json(self, send, status: int, payload: dict) -> None:
        await self._respond(send, status, json.dumps(payload), "application/json")

    async def _login_page(self, send, status: int = 200, message: str = "") -> None:
        note = f"<p>{message}</p>" if message else ""
        await self._respond(send, status, LOGIN_PAGE.replace("__MESSAGE__", note), "text/html; charset=utf-8")

    async def _redirect(self, send, location: str, cookie: Optional[str] = None) -> None:
        extra = [(b"location", location.encode("ascii"))]
        if cookie is not None:
            extra.append((b"set-cookie", cookie.encode("ascii")))
        await self._respond(send, 303, "", "text/plain", extra)

    def _cookie(self, scope, value: str, max_age: int) -> str:
        cookie = f"{COOKIE_NAME}={value}; Path=/; Max-Age={max_age}; HttpOnly; SameSite=Strict"
        if scope.get("scheme") == "https":
            cookie += "; Secure"
        return cookie

    async def _handle_login(self, scope, receive, send) -> None:
        if scope["method"] != "POST":
            await self._login_page(send)
            return

        client = (scope.get("client") or ("unknown", 0))[0]
        if self._lockout.is_locked(client):
            await self._login_page(send, 429, "Too many wrong attempts. Try again in 15 minutes.")
            return

        body = b""
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body += message.get("body", b"")
            if len(body) > MAX_FORM_BYTES:
                await self._login_page(send, 413, "Request too large.")
                return
            if not message.get("more_body"):
                break

        given = parse_qs(body.decode("utf-8", "replace")).get("password", [""])[0]
        if not hmac.compare_digest(given.encode("utf-8"), self.password.encode("utf-8")):
            self._lockout.fail(client)
            await self._login_page(send, 401, "Wrong password.")
            return

        self._lockout.clear(client)
        await self._redirect(send, "/", self._cookie(scope, self._new_token(), SESSION_SECONDS))

    # ---------- ASGI entry ----------
    async def __call__(self, scope, receive, send) -> None:
        kind = scope["type"]
        if kind == "lifespan":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if kind == "http" and path == "/healthz":
            await self._json(send, 200, {"ok": True})
            return

        if not self.password:
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
            else:
                await self._json(send, 503, {"detail": "Site is locked: GD_PASSWORD is not set on the server."})
            return

        if kind == "http" and path == "/login":
            await self._handle_login(scope, receive, send)
            return
        if kind == "http" and path == "/logout":
            await self._redirect(send, "/login", self._cookie(scope, "", 0))
            return

        if self._is_authenticated(scope):
            await self.app(scope, receive, send)
            return

        if kind == "websocket":
            await send({"type": "websocket.close", "code": 1008})
        elif scope["method"] == "GET" and not path.startswith("/api/"):
            await self._redirect(send, "/login")
        else:
            await self._json(send, 401, {"detail": "Login required."})
