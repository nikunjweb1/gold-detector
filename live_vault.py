"""
PIN-Protected Live Algo Trading Vault:
- Default PIN 1234 (changeable)
- Masked Delta & Bybit API keys/secrets
- Separate Options Live ON/OFF & Funding Live ON/OFF toggles
- Safety caps, audit log, and Emergency Kill Switch
"""

import hashlib
import hmac
import os
import secrets
import threading
import time
from typing import Any, Dict, List, Optional

from config import atomic_save_json, data_path, ist_str, load_json, safe_float

DEFAULT_PIN = "1234"
MIN_PIN_LENGTH = 6
PBKDF2_ITERATIONS = 200_000
MAX_FAILURES = 5
LOCKOUT_SECONDS = 15 * 60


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


def _hash_pin(pin: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", pin.strip().encode("utf-8"), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2${PBKDF2_ITERATIONS}${salt.hex()}${digest.hex()}"


def _pin_matches(pin: str, stored: str) -> bool:
    raw = pin.strip().encode("utf-8")
    if stored.startswith("pbkdf2$"):
        _, iterations, salt, expected = stored.split("$")
        actual = hashlib.pbkdf2_hmac("sha256", raw, bytes.fromhex(salt), int(iterations)).hex()
    else:  # legacy unsalted SHA-256
        expected = stored
        actual = hashlib.sha256(raw).hexdigest()
    return hmac.compare_digest(actual, expected)


def _mask_key(val: str) -> str:
    v = (val or "").strip()
    if not v:
        return ""
    if len(v) <= 6:
        return "*" * len(v)
    return v[:3] + ("*" * (len(v) - 6)) + v[-3:]


class LiveVaultEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.filename = "live_vault.json"
        self.lockout = Lockout()
        self._load_or_init()

    def _load_or_init(self) -> None:
        saved = load_json(self.filename, None)
        if isinstance(saved, dict) and "pin_hash" in saved:
            self.data = saved
            self._restrict_file()
        else:
            self.data = {
                "pin_hash": _hash_pin(DEFAULT_PIN),
                "options_live_enabled": False,
                "funding_live_enabled": False,
                "max_trade_inr": 25000.0,
                "max_daily_loss_inr": 10000.0,
                "keys": {
                    "delta_api_key": "",
                    "delta_api_secret": "",
                    "bybit_api_key": "",
                    "bybit_api_secret": "",
                },
                "audit_log": [
                    {"ts": ist_str(), "event": "VAULT_INIT", "detail": "Live Vault initialized (PIN default: 1234)."}
                ],
            }
            self._save_locked()

    def _save_locked(self) -> None:
        atomic_save_json(self.filename, self.data)
        self._restrict_file()

    def _restrict_file(self) -> None:
        """API keys live in this file: readable by the server user only."""
        path = data_path(self.filename)
        if os.path.exists(path):
            os.chmod(path, 0o600)

    def _require_pin_locked(self, pin: str) -> None:
        if self.lockout.is_locked("pin"):
            raise PermissionError("Too many wrong PIN attempts. Try again in 15 minutes.")
        stored = str(self.data.get("pin_hash") or "")
        if not _pin_matches(str(pin or ""), stored):
            self.lockout.fail("pin")
            raise PermissionError("Invalid Vault PIN.")
        self.lockout.clear("pin")
        if not stored.startswith("pbkdf2$"):
            self.data["pin_hash"] = _hash_pin(str(pin))
            self._save_locked()

    def _uses_default_pin_locked(self) -> bool:
        return _pin_matches(DEFAULT_PIN, str(self.data.get("pin_hash") or ""))

    def _append_log_locked(self, event: str, detail: str) -> None:
        log: List[Dict[str, Any]] = self.data.setdefault("audit_log", [])
        log.insert(0, {"ts": ist_str(), "event": event, "detail": detail})
        if len(log) > 100:
            self.data["audit_log"] = log[:100]

    def verify_pin(self, pin: str) -> bool:
        with self.lock:
            try:
                self._require_pin_locked(pin)
            except PermissionError:
                return False
            return True

    def update_keys(self, pin: str, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            self._require_pin_locked(pin)
            new_pin = str(updates.get("new_pin") or "").strip()
            if new_pin and (len(new_pin) < MIN_PIN_LENGTH or new_pin == DEFAULT_PIN):
                raise ValueError(f"The new PIN must have at least {MIN_PIN_LENGTH} characters.")
            if not new_pin and self._uses_default_pin_locked():
                raise ValueError("Set a new PIN in 'Change PIN' before saving anything. 1234 is not safe.")
            keys = self.data.setdefault("keys", {})
            for k in ("delta_api_key", "delta_api_secret", "bybit_api_key", "bybit_api_secret"):
                val = str(updates.get(k) or "").strip()
                if val and "*" not in val:
                    keys[k] = val
            if "max_trade_inr" in updates and updates["max_trade_inr"] is not None:
                self.data["max_trade_inr"] = max(1000.0, safe_float(updates["max_trade_inr"], 25000.0))
            if "max_daily_loss_inr" in updates and updates["max_daily_loss_inr"] is not None:
                self.data["max_daily_loss_inr"] = max(1000.0, safe_float(updates["max_daily_loss_inr"], 10000.0))
            if new_pin:
                self.data["pin_hash"] = _hash_pin(new_pin)
                self._append_log_locked("PIN_CHANGED", "Vault PIN updated.")
            self._append_log_locked("KEYS_UPDATED", "API keys / safety caps saved.")
            self._save_locked()
            return self._public_snapshot_locked()

    def set_live_toggles(self, pin: str, options_live: Optional[bool], funding_live: Optional[bool]) -> Dict[str, Any]:
        with self.lock:
            self._require_pin_locked(pin)
            if (options_live or funding_live) and self._uses_default_pin_locked():
                raise ValueError("Change the default PIN 1234 before enabling live trading.")
            keys = self.data.get("keys") or {}
            has_keys = bool(keys.get("delta_api_key") and keys.get("bybit_api_key"))
            if (options_live or funding_live) and not has_keys:
                raise ValueError("Please save both Delta and Bybit API keys before enabling live trading.")
            if options_live is not None:
                self.data["options_live_enabled"] = bool(options_live)
            if funding_live is not None:
                self.data["funding_live_enabled"] = bool(funding_live)
            self._append_log_locked(
                "LIVE_TOGGLE",
                f"Options Live={self.data['options_live_enabled']}, Funding Live={self.data['funding_live_enabled']}",
            )
            self._save_locked()
            return self._public_snapshot_locked()

    def emergency_kill(self) -> Dict[str, Any]:
        with self.lock:
            self.data["options_live_enabled"] = False
            self.data["funding_live_enabled"] = False
            self._append_log_locked("KILL_SWITCH", "EMERGENCY KILL SWITCH activated — all live algos halted.")
            self._save_locked()
            return self._public_snapshot_locked()

    def _public_snapshot_locked(self) -> Dict[str, Any]:
        keys = self.data.get("keys") or {}
        return {
            "timestamp": ist_str(),
            "options_live_enabled": bool(self.data.get("options_live_enabled", False)),
            "funding_live_enabled": bool(self.data.get("funding_live_enabled", False)),
            "max_trade_inr": safe_float(self.data.get("max_trade_inr"), 25000.0),
            "max_daily_loss_inr": safe_float(self.data.get("max_daily_loss_inr"), 10000.0),
            "delta_key_masked": _mask_key(keys.get("delta_api_key", "")),
            "delta_secret_set": bool(keys.get("delta_api_secret")),
            "bybit_key_masked": _mask_key(keys.get("bybit_api_key", "")),
            "bybit_secret_set": bool(keys.get("bybit_api_secret")),
            "audit_log": list(self.data.get("audit_log") or []),
        }

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return self._public_snapshot_locked()


LIVE_VAULT = LiveVaultEngine()
