import importlib.machinery
import importlib.util
import json
import pathlib
import tempfile
import unittest
from unittest.mock import patch

loader = importlib.machinery.SourceFileLoader("ota_worker", str(pathlib.Path(__file__).resolve().parents[1] / "scripts/can-ota"))
spec = importlib.util.spec_from_loader(loader.name, loader)
ota = importlib.util.module_from_spec(spec)
loader.exec_module(ota)

class TestOTARecovery(unittest.TestCase):
    def test_lock_contention_is_nonfatal(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ota, "STATE", pathlib.Path(tmp)):
            with (ota.STATE / "lock").open("a") as lock:
                ota.fcntl.flock(lock, ota.fcntl.LOCK_EX | ota.fcntl.LOCK_NB)
                ota.main()
            self.assertFalse((ota.STATE / "status.json").exists())

    def test_restore_original_research_state(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ota, "STATE", pathlib.Path(tmp)), patch.object(ota, "command") as command:
            for active in (False, True):
                for enabled in (False, True):
                    ota.write("research-restore.json", dict(active=active, enabled=enabled))
                    ota.restore_research()
                    self.assertEqual(command.call_args_list[-2][0], ("systemctl", "enable" if enabled else "disable", "can-research.service"))
                    self.assertEqual(command.call_args_list[-1][0], ("systemctl", "start" if active else "stop", "can-research.service"))
                    self.assertFalse((ota.STATE / "research-restore.json").exists())

    def test_failed_queue_not_automatically_retried(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ota, "STATE", pathlib.Path(tmp)), patch.object(ota, "installed", return_value="a"*40), patch.object(ota, "install") as install, patch.object(ota.sys, "argv", ["can-ota","scheduled"]):
            ota.write("pending.json", dict(installed="a"*40, available=dict(revision="b"*40)))
            ota.write("install-failed.json", dict(revision="b"*40))
            ota.main()
            install.assert_not_called()

    def test_local_activation_error_visible(self):
        import subprocess
        result = subprocess.CompletedProcess([], 1, "", "ERROR: Required service inactive: mileage-logger.service")
        with patch.object(ota.subprocess, "run", return_value=result):
            with self.assertRaisesRegex(ValueError, "Required service inactive"):
                ota.command("/usr/bin/bash", "/usr/local/libexec/can-ota-activate")

    def test_progress_uses_actual_counts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ota, "STATE", pathlib.Path(tmp)):
            ota.progress("downloading", "Downloading", "a"*40, {}, 64, 256)
            self.assertEqual(ota.read("status.json")["progress"], dict(completed=64,total=256,unit="bytes"))
            ota.progress("installing", "Backup saved", "a"*40, {}, 4, 8)
            self.assertEqual(ota.read("status.json")["progress"], dict(completed=4,total=8,unit="stages"))

    def test_helper_transaction_restores_both_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            state, lib, stage = (root / n for n in ("state", "lib", "stage"))
            for directory in (state, lib, stage):
                directory.mkdir()
            with patch.object(ota, "STATE", state), patch.object(ota, "LIBEXEC", lib), patch.object(ota, "verify_helpers"):
                for asset, dest in ota.HELPERS.items():
                    (lib / dest).write_text("old " + dest)
                    (stage / asset).write_text("new " + dest)
                original = ota.replace_helper
                def fail_once(source, dest):
                    if source == stage / "can-ota-worker":
                        raise OSError("simulated replacement failure")
                    original(source, dest)
                with patch.object(ota, "replace_helper", side_effect=fail_once):
                    with self.assertRaises(OSError):
                        ota.install_helpers(stage, {"revision":"a"*40,"helpers":{n:{} for n in ota.HELPERS}})
                for dest in ota.HELPERS.values():
                    self.assertEqual((lib / dest).read_text(), "old " + dest)
                self.assertFalse((state / "helper-transaction.json").exists())
                ota.install_helpers(stage, {"revision":"a"*40,"helpers":{n:{} for n in ota.HELPERS}})
                for dest in ota.HELPERS.values():
                    self.assertEqual((lib / dest).read_text(), "new " + dest)
                self.assertFalse((state / "helper-transaction.json").exists())

    def test_invalid_helper_digest_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            stage = pathlib.Path(tmp)
            (stage / "can-ota-worker").write_bytes(b"test")
            with self.assertRaisesRegex(ValueError, "integrity"):
                ota.verify_helpers(stage, {"revision":"a"*40,"helpers":{"can-ota-worker":{"size":4,"digest":"sha256:"+"0"*64}}})
