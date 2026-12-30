import datetime as dt
import tempfile
import unittest
from pathlib import Path
from logger import Logger, UK, EVENTS, short_date, remaining_time, countdown_phase, route_stats

class LoggerTests(unittest.TestCase):
    def test_shift(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"shifts.db"
            clock=lambda:dt.datetime(2026,12,26,17,8,2,tzinfo=UK)
            l=Logger(path,clock,lambda:142443)
            self.assertEqual(l.press(1),"started")
            self.assertEqual(l.state,"start_hour")
            self.assertNotIn("mileage_start",l.record)
            self.assertEqual(l.record["session_started_at"],
                             clock().isoformat(timespec="minutes"))
            self.assertIn("17:15",l.record["selection"])
            self.assertEqual(l.record["shift_date"],"26/12/2026")
            l.press(2);l.press(1);l.press(3);l.press(1)
            self.assertIn("16:30",l.record["shift_start_time"])
            self.assertIn("20:00",l.record["selection"])
            l.press(1);l.press(1)
            self.assertEqual(l.state,"event_0")
            l.press(1);l.close()
            readings=iter([142443,142496])
            l=Logger(path,clock,lambda:next(readings))
            self.assertEqual(l.state,"event_1")
            self.assertNotIn("mileage_start",l.record)
            l.press(1)
            self.assertEqual(l.record["mileage_start"],142443)
            self.assertEqual(l.state,"stop_count")
            l.press(3);l.press(1);l.press(2)
            self.assertEqual(l.record["stop_count"],41)
            self.assertEqual(l.record["actual_route_duration_minutes"],210)
            l.press(1);l.press(1)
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
    def test_prestart_countdown(self):
        r={"shift_start_at":"2026-12-27T14:30+00:00","shift_end_at":"2026-12-27T18:00+00:00"}
        for h,m,label,remaining in [(14,20,"Until start","00:10"),(14,30,"Until end","03:30"),(17,59,"Until end","00:01"),(18,0,"Shift time ended","00:00")]:
            stamp=dt.datetime(2026,12,27,h,m,tzinfo=UK)
            self.assertEqual(countdown_phase(r,stamp),label)
            self.assertEqual(remaining_time(r,stamp),remaining)
    def test_cancel(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"shifts.db"
            l=Logger(path,mileage=lambda:142443)
            self.assertFalse(l.cancel())
            l.press(1)
            for _ in range(6):l.press(1)
            l.press(1);l.press(2);l.press(1);l.press(1)
            self.assertEqual(l.state,"complete")
            first=l.id
            l.press(1)
            for _ in range(6):l.press(1)
            l.press(1);l.press(2)
            self.assertEqual(l.state,"event_2")
            cancelled=l.id
            self.assertTrue(l.cancel())
            self.assertEqual(l.record["cancelled_from_state"],"event_2")
            self.assertIsNone(l.poll_mileage())
            l.close()
            l=Logger(path,mileage=lambda:142443)
            self.assertEqual(l.state,"cancelled")
            self.assertFalse(l.cancel())
            l.press(1)
            self.assertEqual(l.state,"start_hour")
            self.assertNotEqual(l.id,cancelled)
            self.assertEqual(l.db.execute("SELECT state FROM shifts WHERE id=?",(first,)).fetchone()[0],"complete")
            self.assertEqual(l.db.execute("SELECT state FROM shifts WHERE id=?",(cancelled,)).fetchone()[0],"cancelled")
            l.close()

    def test_unavailable(self):
        with tempfile.TemporaryDirectory() as tmp:
            def unavailable():raise ValueError("Unavailable")
            l=Logger(Path(tmp)/"shifts.db",mileage=unavailable)
            self.assertEqual(l.press(1),"started")
            self.assertEqual(l.state,"start_hour")
            for _ in range(4):l.press(1)
            l.press(1)
            l.press(1)
            self.assertEqual(l.state,"stop_count")
            l.press(1);l.press(2)
            self.assertEqual(l.state,"event_2")
            self.assertTrue(l.record["mileage_start_pending"])
            self.assertIn("leave_depot_time",l.record)
            self.assertNotIn("mileage_start",l.record)
            l.close()
            l=Logger(Path(tmp)/"shifts.db",mileage=lambda:142450)
            self.assertEqual(l.poll_mileage(),142450)
            self.assertEqual(l.record["mileage_start"],142450)
            self.assertFalse(l.record["mileage_start_pending"])
            l.press(1)
            l.mileage=unavailable
            l.press(1)
            self.assertEqual(l.state,"finishing")
            self.assertIn("last_delivery_time",l.record)
            l.close()
            l=Logger(Path(tmp)/"shifts.db",mileage=lambda:142490)
            self.assertEqual(l.poll_mileage(),142490)
            self.assertEqual(l.state,"complete")
            self.assertEqual(l.record["end_mileage"],142490)
            self.assertEqual(l.record["mileage_start"],142450)
            l.close()

    def test_route_setup_and_stats(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"shifts.db"
            stamp=dt.datetime(2026,12,26,14,0,tzinfo=UK)
            l=Logger(path,lambda:stamp,lambda:142000)
            l.press(1)
            for _ in range(6):l.press(1)
            self.assertEqual(l.state,"stop_count")
            l.press(2);l.close()
            l=Logger(path,lambda:stamp,lambda:142000)
            self.assertEqual(l.record["stop_count_selection"],39)
            l.press(3);l.press(1);l.press(3)
            self.assertEqual(l.record["route_duration_selection"],210)
            l.press(2);l.press(1)
            self.assertEqual(l.state,"event_2")
            self.assertTrue(l.record["route_duration_changed"])
            self.assertEqual(l.record["actual_route_duration_minutes"],195)
            self.assertEqual(l.record["shift_end_time"],"17:30")
            l.press(1)
            self.assertEqual(l.state,"event_3")
            self.assertEqual(route_stats(l.record,stamp+dt.timedelta(minutes=45),142012),(25,12,150))
            self.assertEqual(route_stats(l.record,stamp+dt.timedelta(hours=5),None),(0,None,0))
            l.close()

class BookmarkTests(unittest.TestCase):
    def test_b2_reserved(self):
        from logger import b2_reserved
        for state in ("start_hour","start_minute","end_hour","end_minute",
                      "stop_count","route_question","route_duration"):
            self.assertTrue(b2_reserved(state),state)
        for state in ("idle","complete","cancelled","await_logging","event_0",
                      "event_1","event_2","event_3","finishing","start_select","end_select"):
            self.assertFalse(b2_reserved(state),state)

if __name__=="__main__":unittest.main()
