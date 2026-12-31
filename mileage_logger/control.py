"""Shared mileage controls; mutations run exclusively on the OLED event loop."""
import datetime as dt
import hashlib
import json
import os
import queue
import socketserver
import threading
from logger import UK, scheduled_duration

def snapshot(logger):
    record=dict(logger.record)
    revision=hashlib.sha256(json.dumps([logger.id,logger.state,record],sort_keys=True).encode()).hexdigest()
    return {"id":logger.id,"state":logger.state,"record":record,"revision":revision,"now":logger.clock().isoformat(timespec="seconds")}

def details(request,r):
    if "stop_count" in request:
        n=request["stop_count"]
        if type(n) is not int or not 1<=n<=999: raise ValueError("Invalid stop count")
        r["stop_count"]=n
    if "duration_minutes" in request:
        n=request["duration_minutes"]
        if type(n) is not int or not 1<=n<=1440: raise ValueError("Invalid duration")
        r["actual_route_duration_minutes"]=n
        r["route_duration_changed"]=n!=scheduled_duration(r)

def apply(logger, request):
    if request.get("action")=="status":
        return snapshot(logger)
    if request.get("revision")!=snapshot(logger)["revision"]:
        raise ValueError("Shift changed; refresh before trying again")
    action=request.get("action")
    r=dict(logger.record)
    if action=="queue":
        if logger.state not in ("idle","complete","cancelled"):
            raise ValueError("An unfinished shift already exists")
        start=dt.datetime.fromisoformat(request["start"])
        end=dt.datetime.fromisoformat(request["end"])
        if start.tzinfo is None: start=start.replace(tzinfo=UK)
        if end.tzinfo is None: end=end.replace(tzinfo=UK)
        start=start.astimezone(UK);end=end.astimezone(UK)
        if not 0<(end.timestamp()-start.timestamp())<=86400:
            raise ValueError("Shift end must follow start within 24 hours")
        pay=request.get("pay_pence")
        if type(pay) is not int or not 0<=pay<=1000000: raise ValueError("Invalid pay")
        r={"shift_date":start.strftime("%d/%m/%Y"),"shift_start_at":start.isoformat(timespec="minutes"),"shift_end_at":end.isoformat(timespec="minutes"),"shift_start_time":start.strftime("%H:%M"),"shift_end_time":end.strftime("%H:%M"),"pay_pence":pay,"track_stops":True}
        details(request,r)
        logger.persist("queued",r,new=True)
    elif action=="next":
        if logger.state not in ("queued","event_0","event_1","event_2","event_3"): raise ValueError("Not awaiting a delivery event")
        if logger.state=="event_3" and "delivery_stops" not in r: raise ValueError("Existing OLED shift has no measured stop tracking")
        logger.press(1)
    elif action=="details":
        if logger.state not in ("queued","event_0","event_1","stop_count","route_question","route_duration"): raise ValueError("Route setup already finished")
        details(request,r)
        state=logger.state
        if state in ("stop_count","route_question","route_duration"):
            if r.get("stop_count") and r.get("actual_route_duration_minutes"):
                state="event_2"
            elif r.get("stop_count"):
                state="route_question"
        logger.persist(state,r)
    else: raise ValueError("Unknown action")
    return snapshot(logger)

def serve(path,commands):
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            self.request.settimeout(5)
            try:
                raw=self.rfile.readline(16385)
                if len(raw)>16384: raise ValueError("Request too large")
                req=json.loads(raw)
                reply=queue.Queue(maxsize=1)
                commands.put_nowait((req,reply))
                result=reply.get(timeout=8)
            except Exception as e:
                result={"error":str(e) or "Mileage logger unavailable"}
            self.wfile.write(json.dumps(result).encode()+b"\n")
    if os.path.exists(path): os.unlink(path)
    server=socketserver.UnixStreamServer(path,Handler)
    os.chmod(path,0o600)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    return server
