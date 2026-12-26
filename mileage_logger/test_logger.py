import datetime as dt
import tempfile
import unittest
from pathlib import Path
from logger import Logger, UK, EVENTS

class LoggerTests(unittest.TestCase):
    def test_shift(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"shifts.db"
            clock=lambda:dt.datetime(2026,12,26,17,8,2,tzinfo=UK)
            l=Logger(path,clock,lambda:142443)
            self.assertEqual(l.press(1),"started")
            self.assertIn("17:15",l.record["selection"])
            l.press(1);l.press(2);l.press(1);l.press(3);l.press(1)
            self.assertIn("16:30",l.record["shift_start_time"])
            self.assertIn("20:00",l.record["selection"])
            l.press(1);l.press(1);l.press(1)
            self.assertEqual(l.state,"event_0")
            l.press(1);l.close()
            l=Logger(path,clock,lambda:142496)
            self.assertEqual(l.state,"event_1")
            for _ in range(3):l.press(1)
            self.assertEqual(l.state,"complete")
            self.assertEqual(l.record["end_mileage"],142496)
            self.assertTrue(all(k in l.record for k in EVENTS))
            l.close()
    def test_unavailable(self):
        with tempfile.TemporaryDirectory() as tmp:
            def unavailable():raise ValueError("Unavailable")
            l=Logger(Path(tmp)/"shifts.db",mileage=unavailable)
            with self.assertRaises(ValueError):l.press(1)
            self.assertEqual(l.state,"idle")
            l.close()

if __name__=="__main__":unittest.main()
