"""
PIN-Protected Live Algo Trading Vault:
- Default PIN 1234 (changeable)
- Masked Delta & Bybit API keys/secrets
- Separate Options Live ON/OFF & Funding Live ON/OFF toggles
- Safety caps, audit log, and Emergency Kill Switch
"""

import hashlib
import threading
from typing import Any, Dict, List, Optional

from config import atomic_save_json, ist_str, load_json, safe_float


def _hash_pin(pin: str) -> str:
    return hashlib.sha256(pin.strip().encode("utf-8")).hexdigest()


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
        self._load_or_init()

    def _load_or_init(self) -> None:
        saved = load_json(self.filename, None)
        if isinstance(saved, dict) and "pin_hash" in saved:
            self.data = saved
        else:
            self.data = {
                "pin_hash": _hash_pin("1234"),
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

    def _append_log_locked(self, event: str, detail: str) -> None:
        log: List[Dict[str, Any]] = self.data.setdefault("audit_log", [])
        log.insert(0, {"ts": ist_str(), "event": event, "detail": detail})
        if len(log) > 100:
            self.data["audit_log"] = log[:100]

    def verify_pin(self, pin: str) -> bool:
        with self.lock:
            return _hash_pin(str(pin or "")) == self.data.get("pin_hash")

    def update_keys(self, pin: str, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            if _hash_pin(str(pin or "")) != self.data.get("pin_hash"):
                raise PermissionError("Invalid Vault PIN.")
            keys = self.data.setdefault("keys", {})
            for k in ("delta_api_key", "delta_api_secret", "bybit_api_key", "bybit_api_secret"):
                val = str(updates.get(k) or "").strip()
                if val and "*" not in val:
                    keys[k] = val
            if "max_trade_inr" in updates and updates["max_trade_inr"] is not None:
                self.data["max_trade_inr"] = max(1000.0, safe_float(updates["max_trade_inr"], 25000.0))
            if "max_daily_loss_inr" in updates and updates["max_daily_loss_inr"] is not None:
                self.data["max_daily_loss_inr"] = max(1000.0, safe_float(updates["max_daily_loss_inr"], 10000.0))
            if updates.get("new_pin"):
                np = str(updates["new_pin"]).strip()
                if len(np) >= 4:
                    self.data["pin_hash"] = _hash_pin(np)
                    self._append_log_locked("PIN_CHANGED", "Vault PIN updated.")
            self._append_log_locked("KEYS_UPDATED", "API keys / safety caps saved.")
            self._save_locked()
            return self._public_snapshot_locked()

    def set_live_toggles(self, pin: str, options_live: Optional[bool], funding_live: Optional[bool]) -> Dict[str, Any]:
        with self.lock:
            if _hash_pin(str(pin or "")) != self.data.get("pin_hash"):
                raise PermissionError("Invalid Vault PIN.")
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
