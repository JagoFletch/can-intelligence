import queue
import unittest
from unittest.mock import patch, MagicMock
import urllib.error
from export_worker import run_export

class ExportWorkerTests(unittest.TestCase):
    def test_empty_queue_never_contacts_network(self):
        events = queue.Queue()
        with patch("export_worker.pending_shifts", return_value=[]), patch("export_worker.load_config") as config, patch("export_worker.urllib.request.urlopen") as request:
            run_export("unused", events)
            config.assert_not_called()
            request.assert_not_called()
        self.assertEqual(events.get_nowait(), ("export_result", "empty"))
        self.assertTrue(events.empty())

    def test_offline_retains_pending(self):
        events = queue.Queue()
        with patch("export_worker.pending_shifts", return_value=[(1,{})]), patch("export_worker.load_config", return_value={"url":"https://example.invalid"}), patch("export_worker.urllib.request.urlopen", side_effect=urllib.error.URLError("offline")), patch("export_worker.export_pending") as upload:
            run_export("unused", events)
            upload.assert_not_called()
        self.assertEqual(events.get_nowait(), ("export_result", "offline"))

    def test_success_and_partial_failure(self):
        for result, expected in [({"errors":[],"exported":1},"success"),({"errors":[{}],"exported":1},"failed")]:
            with self.subTest(expected=expected):
                events = queue.Queue()
                response = MagicMock()
                response.__enter__.return_value.read.return_value = '{"status":"online"}'
                with patch("export_worker.pending_shifts", return_value=[(1,{})]), patch("export_worker.load_config", return_value={"url":"https://example.invalid"}), patch("export_worker.urllib.request.urlopen", return_value=response), patch("export_worker.export_pending", return_value=result):
                    run_export("unused", events)
                self.assertEqual(events.get_nowait(), ("export_started", None))
                self.assertEqual(events.get_nowait(), ("export_result", expected))
                self.assertTrue(events.empty())

if __name__ == "__main__":
    unittest.main()
