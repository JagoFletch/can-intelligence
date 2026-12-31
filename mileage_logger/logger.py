"""Independent mileage logger; no CAN transmission or capture changes."""
import datetime as dt
import json
import sqlite3
from zoneinfo import ZoneInfo

UK = ZoneInfo("Europe/London")
EVENTS = ("cage_start_time", "leave_depot_time", "first_delivery_time", "last_delivery_time")
LABELS = ("Cage scan", "Leave depot", "First delivery", "Last delivery")

def now():
    return dt.datetime.now(UK)

def short_date(value):
    try:
        date = dt.datetime.strptime(value, "%d/%m/%Y")
    except ValueError:
        date = dt.datetime.fromisoformat(value)
    day = date.day
    suffix = "th" if 11 <= day <= 13 else {1:"st",2:"nd",3:"rd"}.get(day%10,"th")
    return date.strftime("%a ") + str(day) + suffix

def countdown_phase(record, stamp):
    start = record.get("shift_start_at")
    if start and stamp.timestamp() < dt.datetime.fromisoformat(start).timestamp():
        return "Until start"
    end = record.get("shift_end_at")
    if end and stamp.timestamp() >= dt.datetime.fromisoformat(end).timestamp():
        return "Shift time ended"
    return "Until end"

def remaining_time(record, stamp):
    end = record.get("shift_start_at") if countdown_phase(record, stamp) == "Until start" else record.get("shift_end_at")
    if not end:
        return "--:--"
    seconds = dt.datetime.fromisoformat(end).timestamp() - stamp.timestamp()
    minutes = max(0, int((seconds + 59.999999)//60))
    return f"{minutes//60:02d}:{minutes%60:02d}"

ROUTE_SETUP = ("stop_count", "route_question", "route_duration")
MILEAGE_STATES = ROUTE_SETUP + ("event_2", "event_3", "finishing")

def scheduled_duration(record):
    start = dt.datetime.fromisoformat(record["shift_start_at"])
    end = dt.datetime.fromisoformat(record["shift_end_at"])
    return max(15, int((end.timestamp()-start.timestamp())//60))

def route_stats(record, stamp, live_miles):
    """Target pace, not measured delivery progress."""
    first = record.get("first_delivery_time_at")
    elapsed = max(0, stamp.timestamp()-dt.datetime.fromisoformat(first).timestamp()) if first else 0
    count = record.get("stop_count")
    stops = max(0, count-len(record["delivery_stops"])) if count is not None and "delivery_stops" in record else max(0, count-int(elapsed//180)) if count is not None and first else None
    duration = record.get("actual_route_duration_minutes")
    if duration is None and record.get("shift_start_at") and record.get("shift_end_at"):
        duration = scheduled_duration(record)
    minutes = max(0, int((duration*60-elapsed+59.999999)//60)) if duration is not None and first else None
    start = record.get("mileage_start")
    miles = live_miles-start if start is not None and live_miles is not None and live_miles>=start else None
    return stops, miles, minutes

def odometer():
    import urllib.request
    with urllib.request.urlopen("http://127.0.0.1:8090/api/status", timeout=2) as response:
        data = json.load(response)
    if not data.get("odometer_ready") or data.get("network_type") != "physical":
        raise ValueError("Odometer unavailable")
    miles = int(data["odometer_miles"])
    if miles <= 0:
        raise ValueError("Invalid odometer")
    return miles

class Logger:
    def __init__(self, path, clock=now, mileage=odometer):
        self.clock, self.mileage = clock, mileage
        self.db = sqlite3.connect(path)
        self.db.execute("CREATE TABLE IF NOT EXISTS shifts (id INTEGER PRIMARY KEY, state TEXT NOT NULL, record TEXT NOT NULL)")
        self.db.commit()
        row = self.db.execute("SELECT id,state,record FROM shifts ORDER BY id DESC LIMIT 1").fetchone()
        self.id, self.state, self.record = (row[0],row[1],json.loads(row[2])) if row else (None,"idle",{})

    def persist(self, state, record, new=False):
        with self.db:
            if new:
                cursor = self.db.execute("INSERT INTO shifts(state,record) VALUES(?,?)",(state,json.dumps(record)))
                ident = cursor.lastrowid
            else:
                ident = self.id
                self.db.execute("UPDATE shifts SET state=?,record=? WHERE id=?",(state,json.dumps(record),ident))
        self.id,self.state,self.record = ident,state,record

    def cancel(self):
        """Cancel only the current unfinished session, retaining its audit record."""
        if self.state in ("idle","complete","cancelled"):
            return False
        record=dict(self.record)
        record["cancelled_at"]=self.clock().isoformat(timespec="minutes")
        record["cancelled_from_state"]=self.state
        self.persist("cancelled",record)
        return True

    def press(self, button):
        state, record = self.state, dict(self.record)
        if button not in (1,2,3):
            return
        if state in ("idle","complete","cancelled","await_logging"):
            new_session = state != "await_logging"
            if button != 1:
                return
            stamp = self.clock()
            # Round to nearest quarter hour, including midnight rollover.
            rounded = (stamp + dt.timedelta(minutes=7,seconds=30)).replace(second=0,microsecond=0)
            rounded = rounded.replace(minute=rounded.minute//15*15)
            self.persist("start_hour",{"shift_date":stamp.strftime("%d/%m/%Y"),
                "session_started_at":stamp.isoformat(timespec="minutes"),"selection":rounded.isoformat(timespec="minutes")},new=new_session)
            return "started"
        if state.startswith(("start_","end_")):
            kind, phase = state.split("_")
            selected = dt.datetime.fromisoformat(record["selection"])
            if button in (2,3):
                if phase not in ("hour","minute"):
                    return
                delta = (60 if phase=="hour" else 15) * (1 if button==3 else -1)
                # Minute editing wraps within the selected hour; hour editing can cross midnight.
                if phase=="minute":
                    selected=selected.replace(minute=(selected.minute+delta)%60)
                else:
                    selected += dt.timedelta(minutes=delta)
                record["selection"]=selected.isoformat(timespec="minutes")
                self.persist(state,record)
                return
            if phase=="select":
                self.persist(kind+"_hour",record)
            elif phase=="hour":
                self.persist(kind+"_minute",record)
            elif kind=="start":
                record["shift_start_time"]=selected.strftime("%H:%M")
                record["shift_start_at"]=selected.isoformat(timespec="minutes")
                record["selection"]=(selected+dt.timedelta(hours=3,minutes=30)).isoformat(timespec="minutes")
                self.persist("end_hour",record)
            else:
                start=dt.datetime.fromisoformat(record.get("shift_start_at",record["shift_start_time"]))
                if selected<=start:
                    raise ValueError("End must follow start")
                record["shift_end_time"]=selected.strftime("%H:%M")
                record["shift_end_at"]=selected.isoformat(timespec="minutes")
                record.pop("selection",None)
                self.persist("event_0",record)
            return
        if state == "queued":
            if button == 1:
                record["session_started_at"]=self.clock().isoformat(timespec="seconds")
                self.persist("event_0",record)
            return
        if state == "stop_count":
            if button in (2,3):
                record["stop_count_selection"]=max(0,min(999,record["stop_count_selection"]+(1 if button==3 else -1)))
                self.persist(state,record)
            else:
                record["stop_count"]=record.pop("stop_count_selection")
                self.persist("route_question",record)
            return
        if state == "route_question":
            if button == 1:
                return
            duration=scheduled_duration(record)
            if button == 2:
                record["route_duration_changed"]=False
                record["actual_route_duration_minutes"]=duration
                self.persist("event_2",record)
            else:
                record["route_duration_selection"]=duration
                self.persist("route_duration",record)
            return
        if state == "route_duration":
            if button in (2,3):
                record["route_duration_selection"]=max(15,min(1425,record["route_duration_selection"]+(15 if button==3 else -15)))
                self.persist(state,record)
            else:
                record["actual_route_duration_minutes"]=record.pop("route_duration_selection")
                record["route_duration_changed"]=record["actual_route_duration_minutes"]!=scheduled_duration(record)
                self.persist("event_2",record)
            return
        if state=="event_3" and button==1 and "delivery_stops" in record:
            self.complete_stop()
            return
        if state.startswith("event_") and button==1:
            index=int(state.split("_")[1])
            stamp=self.clock()
            record[EVENTS[index]]=stamp.strftime("%H:%M")
            record[EVENTS[index]+"_at"]=stamp.isoformat(timespec="minutes")
            if index==1:
                # Replace any pre-departure mileage from older unfinished sessions.
                record.pop("mileage_start",None)
                record.pop("mileage_start_at",None)
                record["mileage_start_pending"]=True
            if index==1:
                record["stop_count_selection"]=40
            if index==3:
                record["end_mileage_pending"]=True
            if index==1 and record.get("stop_count") and record.get("actual_route_duration_minutes"):
                self.persist("event_2",record)
            elif index==1 and record.get("stop_count"):
                self.persist("route_question",record)
            elif index==2 and record.get("track_stops") and record.get("stop_count"):
                record["delivery_stops"]=[stamp.isoformat(timespec="seconds")]
                if record["stop_count"]==1:
                    record["last_delivery_time"]=stamp.strftime("%H:%M")
                    record["last_delivery_time_at"]=stamp.isoformat(timespec="seconds")
                    record["end_mileage_pending"]=True
                    self.persist("finishing",record)
                else:
                    self.persist("event_3",record)
            else:
                self.persist("stop_count" if index==1 else "finishing" if index==3 else "event_"+str(index+1),record)
            if index in (1,3) or self.state=="finishing":
                self.poll_mileage()

    def complete_stop(self):
        if self.state!="event_3" or "delivery_stops" not in self.record:
            raise ValueError("No tracked delivery in progress")
        record=dict(self.record)
        stops=list(record["delivery_stops"])
        if len(stops)>=record["stop_count"]:
            raise ValueError("All stops already recorded")
        stamp=self.clock()
        stops.append(stamp.isoformat(timespec="seconds"))
        record["delivery_stops"]=stops
        if len(stops)==record["stop_count"]:
            record["last_delivery_time"]=stamp.strftime("%H:%M")
            record["last_delivery_time_at"]=stamp.isoformat(timespec="seconds")
            record["end_mileage_pending"]=True
            self.persist("finishing",record)
            self.poll_mileage()
        else:
            self.persist("event_3",record)

    def poll_mileage(self):
        """Resolve durable pending readings; never overwrite a captured start."""
        if self.state not in MILEAGE_STATES:
            return None
        try:
            miles=self.mileage()
        except Exception:
            return None
        record=dict(self.record)
        stamp=self.clock().isoformat(timespec="minutes")
        changed=False
        if record.get("mileage_start_pending"):
            record["mileage_start"]=miles
            record["mileage_start_at"]=stamp
            record["mileage_start_pending"]=False
            changed=True
        if self.state=="finishing" and record.get("end_mileage_pending"):
            if changed or record.get("mileage_start") is None or miles<record["mileage_start"]:
                if changed:self.persist(self.state,record)
                return None
            record["end_mileage"]=miles
            record["end_mileage_at"]=stamp
            record["end_mileage_pending"]=False
            self.persist("complete",record)
        elif changed:
            self.persist(self.state,record)
        return miles

    def close(self):
        self.db.close()


def b2_reserved(state):
    """True only where B2 has a defined mileage-logger action."""
    return state in ("start_hour", "start_minute", "end_hour", "end_minute",
                     "stop_count", "route_question", "route_duration")

def save_interesting_place():
    """Ask the local passive CAN receiver to save its current fresh position."""
    import urllib.request
    request = urllib.request.Request(
        "http://127.0.0.1:8090/api/interesting-places",
        data=b"", method="POST",
    )
    with urllib.request.urlopen(request, timeout=2) as response:
        if response.status != 201:
            raise ValueError("Place not saved")
        return json.load(response)
