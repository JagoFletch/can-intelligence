import datetime as dt
import tempfile
import unittest
from logger import Logger, UK
from control import apply, snapshot

class ControlTest(unittest.TestCase):
    def test_queue_and_stop_tracking(self):
        with tempfile.TemporaryDirectory() as tmp:
            l=Logger(tmp+"/test.db",clock=lambda:dt.datetime(2026,12,31,14,0,tzinfo=UK),mileage=lambda:142000)
            def call(action,**kw): return apply(l,dict(action=action,revision=snapshot(l)["revision"],**kw))
            call("queue",start="2026-12-31T13:00",end="2026-12-31T16:30",pay_pence=6300,stop_count=3,duration_minutes=210)
            self.assertEqual(l.state,"queued")
            for _ in range(4): call("next")
            self.assertEqual(l.state,"event_3")
            self.assertEqual(len(l.record["delivery_stops"]),1)
            old=snapshot(l)["revision"]
            call("next")
            with self.assertRaises(ValueError): apply(l,{"action":"next","revision":old})
            call("next")
            self.assertEqual(l.state,"complete")
            self.assertEqual(len(l.record["delivery_stops"]),3)
            self.assertEqual(l.record["pay_pence"],6300)
            l.close()
