"""Live Vault PIN protection. Needs no third-party packages."""

import hashlib
import os
import sys
import tempfile
import unittest

os.environ["GD_DATA_DIR"] = tempfile.mkdtemp(prefix="gd_sec_")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from live_vault import LiveVaultEngine  # noqa: E402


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
