import datetime as dt
import tempfile
import unittest
from pathlib import Path
from logger import Logger, UK, EVENTS, short_date, remaining_time

class LoggerTests(unittest.TestCase):
    def test_shift(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"shifts.db"
            clock=lambda:dt.datetime(2026,12,26,17,8,2,tzinfo=UK)
            l=Logger(path,clock,lambda:142443)
            self.assertEqual(l.press(1),"started")
            self.assertIn("17:15",l.record["selection"])
            self.assertEqual(l.record["shift_date"],"26/12/2026")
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
            self.assertTrue(all(l.record[k]=="17:08" for k in EVENTS))
            self.assertEqual(l.record["shift_start_time"],"16:30")
            self.assertEqual(l.record["shift_end_time"],"20:00")
            self.assertEqual(remaining_time(l.record,clock()),"02:52")
            l.close()
    def test_display_date_and_countdown(self):
        self.assertEqual(short_date("26/12/2026"),"Sat 26th")
        self.assertEqual(short_date("01/01/2027"),"Fri 1st")
        self.assertEqual(short_date("11/01/2027"),"Mon 11th")
        r={"shift_end_at":"2026-12-27T01:00+00:00"}
        self.assertEqual(remaining_time(r,dt.datetime(2026,12,26,23,30,tzinfo=UK)),"01:30")
        self.assertEqual(remaining_time(r,dt.datetime(2026,12,27,2,0,tzinfo=UK)),"00:00")
    def test_unavailable(self):
        with tempfile.TemporaryDirectory() as tmp:
            def unavailable():raise ValueError("Unavailable")
            l=Logger(Path(tmp)/"shifts.db",mileage=unavailable)
            with self.assertRaises(ValueError):l.press(1)
            self.assertEqual(l.state,"idle")
            l.close()

if __name__=="__main__":unittest.main()
