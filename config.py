"""
Shared configuration, atomic JSON persistence, legacy data migration,
IST helpers, and Bybit endpoint fallback logic.
"""

from datetime import datetime, timedelta, timezone
import json
import os
import shutil
import threading
from typing import Any, Dict, List, Optional
import requests

IST = timezone(timedelta(hours=5, minutes=30))
SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")

DELTA_BASE_URL = "https://api.india.delta.exchange"
DELTA_TICKERS_URL = f"{DELTA_BASE_URL}/v2/tickers"
DELTA_PRODUCTS_URL = f"{DELTA_BASE_URL}/v2/products"

BYBIT_DIRECT_BASES = (
    "https://api.bybit.com",
    "https://api.bytick.com",
    "https://api.bybit.global",
)

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "GoldDetector/7.0"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}


def _resolve_data_dir() -> str:
    env_dir = os.environ.get("GD_DATA_DIR", "").strip()
    if env_dir:
        os.makedirs(env_dir, exist_ok=True)
        return env_dir
    base_dir = os.path.dirname(os.path.abspath(__file__))
    d = os.path.join(base_dir, "data")
    os.makedirs(d, exist_ok=True)
    return d


DATA_DIR = _resolve_data_dir()
_FILE_LOCK = threading.Lock()


def data_path(filename: str) -> str:
    return os.path.join(DATA_DIR, filename)


def migrate_legacy_file(filename: str) -> str:
    """If filename exists in parent dir or CWD but not in DATA_DIR, copy it safely."""
    dst = data_path(filename)
    if os.path.exists(dst):
        return dst
    parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidates = [
        os.path.join(parent_dir, filename),
        os.path.join(os.getcwd(), filename),
    ]
    for src in candidates:
        if os.path.exists(src) and os.path.abspath(src) != os.path.abspath(dst):
            try:
                shutil.copy2(src, dst)
                break
            except Exception:
                pass
    return dst


def load_json(filename: str, default: Any) -> Any:
    path = migrate_legacy_file(filename)
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def atomic_save_json(filename: str, payload: Any) -> None:
    path = data_path(filename)
    tmp = path + ".tmp"
    with _FILE_LOCK:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)


def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def ist_now() -> datetime:
    return datetime.now(IST)


def ist_str(dt: Optional[datetime] = None) -> str:
    d = dt or ist_now()
    return d.strftime("%Y-%m-%d %H:%M:%S IST")


_RUNTIME_LOCK = threading.Lock()
_RUNTIME_CFG: Dict[str, Any] = load_json(
    "runtime_config.json",
    {"bybit_worker_url": os.environ.get("BYBIT_WORKER_URL", "").strip()},
)


def get_bybit_worker_base() -> str:
    with _RUNTIME_LOCK:
        return str(_RUNTIME_CFG.get("bybit_worker_url") or "").strip().rstrip("/")


def set_bybit_worker_base(url: str) -> str:
    clean = str(url or "").strip().rstrip("/")
    if clean.endswith("/v5/market/tickers"):
        clean = clean[: -len("/v5/market/tickers")].rstrip("/")
    if clean and not clean.startswith("https://"):
        raise ValueError("Proxy URL must start with https://")
    with _RUNTIME_LOCK:
        _RUNTIME_CFG["bybit_worker_url"] = clean
        atomic_save_json("runtime_config.json", _RUNTIME_CFG)
    return clean


def bybit_request_json(endpoint_path: str, params: Dict[str, Any], timeout: float = 5.0) -> Dict[str, Any]:
    """
    Try configured Cloudflare Worker first (if set), then automatically fall back
    to direct Bybit endpoints so DNS or regional blocks don't break scanning.
    """
    worker = get_bybit_worker_base()
    bases: List[str] = []
    if worker:
        bases.append(worker)
    for b in BYBIT_DIRECT_BASES:
        if b not in bases:
            bases.append(b)

    errors: List[str] = []
    for base in bases:
        url = f"{base}{endpoint_path}"
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and payload.get("retCode", 0) not in (0, None):
                raise RuntimeError(f"retCode={payload.get('retCode')} retMsg={payload.get('retMsg')}")
            return payload if isinstance(payload, dict) else {}
        except Exception as exc:
            errors.append(f"{base}: {exc}")
    raise RuntimeError(" | ".join(errors))
