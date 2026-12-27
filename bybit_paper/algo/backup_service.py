"""
Online SQLite Hot Backup Service for Permanent Trade History Protection.

Uses SQLite's native `Connection.backup()` API so backups are 100% transactionally
consistent even while live WebSocket trades are writing to WAL mode.
Stores compressed `.db.gz` snapshots outside Git in `~/gold-detector-data/backups/`
(30-file local retention) and optionally uploads to `gdrive5tb:gold_detector_backups/paper_ledger/`.
"""

import glob
import gzip
import os
import shutil
import sqlite3
import subprocess
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

IST_OFFSET = 19800


class LedgerBackupService:
    def __init__(
        self,
        db_path: str,
        backup_dir: str = "",
        remote: str = "gdrive5tb",
        remote_folder: str = "gold_detector_backups/paper_ledger",
        retain_local: int = 30,
    ):
        self.db_path = db_path
        self.backup_dir = backup_dir or os.path.join(os.path.dirname(os.path.abspath(db_path)), "backups")
        self.remote = remote
        self.remote_folder = remote_folder
        self.retain_local = int(retain_local)
        self._lock = threading.Lock()
        self.last_backup_ts_ms: int = 0
        self.last_backup_file: str = ""
        self.last_cloud_status: str = "Not run yet"

    def run_backup(self, upload_cloud: bool = True) -> Dict[str, Any]:
        with self._lock:
            os.makedirs(self.backup_dir, exist_ok=True)
            stamp = datetime.fromtimestamp(time.time() + IST_OFFSET, tz=timezone.utc).strftime("%Y%m%d_%H%M%S_IST")
            tmp_db = os.path.join(self.backup_dir, f".tmp_{stamp}.db")
            gz_path = os.path.join(self.backup_dir, f"bybit_paper_{stamp}.db.gz")

            src = sqlite3.connect(self.db_path, timeout=15.0)
            dst = sqlite3.connect(tmp_db)
            try:
                src.backup(dst)
            finally:
                dst.close()
                src.close()

            with open(tmp_db, "rb") as f_in, gzip.open(gz_path, "wb", compresslevel=6) as f_out:
                shutil.copyfileobj(f_in, f_out)
            try:
                os.remove(tmp_db)
            except OSError:
                pass

            size_kb = round(os.path.getsize(gz_path) / 1024.0, 2)
            # Local retention pruning
            all_baks = sorted(glob.glob(os.path.join(self.backup_dir, "bybit_paper_*.db.gz")))
            if len(all_baks) > self.retain_local:
                for old_p in all_baks[:-self.retain_local]:
                    try:
                        os.remove(old_p)
                    except OSError:
                        pass

            cloud_status = "Skipped (local only)"
            if upload_cloud and shutil.which("rclone"):
                dst_rem = f"{self.remote}:{self.remote_folder}/{os.path.basename(gz_path)}"
                try:
                    proc = subprocess.run(
                        ["rclone", "copyto", gz_path, dst_rem, "--retries", "2", "--timeout", "60s"],
                        capture_output=True, text=True, timeout=90, check=False,
                    )
                    if proc.returncode == 0:
                        cloud_status = f"Synced to {dst_rem}"
                    else:
                        cloud_status = f"Local OK; cloud warning: {(proc.stderr or proc.stdout).strip()[:120]}"
                except Exception as exc:
                    cloud_status = f"Local OK; cloud warning: {str(exc)[:120]}"
            elif upload_cloud:
                cloud_status = "Local OK (rclone not installed)"

            self.last_backup_ts_ms = int(time.time() * 1000)
            self.last_backup_file = os.path.basename(gz_path)
            self.last_cloud_status = cloud_status
            return {
                "ok": True,
                "file": os.path.basename(gz_path),
                "path": gz_path,
                "size_kb": size_kb,
                "cloud_status": cloud_status,
                "local_count": len(glob.glob(os.path.join(self.backup_dir, "bybit_paper_*.db.gz"))),
                "ts_ms": self.last_backup_ts_ms,
            }

    def list_backups(self) -> Dict[str, Any]:
        os.makedirs(self.backup_dir, exist_ok=True)
        files = sorted(glob.glob(os.path.join(self.backup_dir, "bybit_paper_*.db.gz")), reverse=True)
        items: List[Dict[str, Any]] = []
        for p in files[:30]:
            items.append({
                "file": os.path.basename(p),
                "size_kb": round(os.path.getsize(p) / 1024.0, 2),
                "mtime_ms": int(os.path.getmtime(p) * 1000),
            })
        return {
            "db_path": self.db_path,
            "backup_dir": self.backup_dir,
            "last_backup_ts_ms": self.last_backup_ts_ms,
            "last_backup_file": self.last_backup_file,
            "last_cloud_status": self.last_cloud_status,
            "backups": items,
        }
