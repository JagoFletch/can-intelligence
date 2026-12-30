"""Hardware-independent OLED network status rendering."""
import json
import math
import time
from pathlib import Path

STATUS = Path("/run/mileage-network-status.json")

def read_status(path=STATUS, now=None):
    now = time.time() if now is None else now
    try:
        data = json.loads(path.read_text())
        age = now - data["updated_at"]
        if not 0 <= age <= 30:
            raise ValueError("stale status")
        if data["mode"] not in ("automatic", "hotspot_only"):
            raise ValueError("invalid mode")
        for key in ("wifi", "hotspot"):
            if not isinstance(data[key]["state"], str) or not isinstance(data[key]["ssid"], str):
                raise ValueError("invalid status")
        return data
    except (OSError, ValueError, KeyError, TypeError):
        return {"mode":"unknown", "wifi":{"state":"error","ssid":""},
                "hotspot":{"state":"error","ssid":""}}

def draw_network(d, font, status, stamp):
    # All pixels remain inside the 128x64 panel, including burn-in offset.
    dx = int(stamp // 60) % 3 - 1
    dy = int(stamp // 180) % 3 - 1
    phase = int(stamp * 2) % 4
    single = status["mode"] == "hotspot_only"
    def label(x, name, width):
        # Long SSIDs scroll by character without changing the saved SSID.
        if d.textlength(name, font=font) > width:
            padded = name + "   "
            start = int(stamp * 2) % len(padded)
            name = padded[start:] + padded[:start]
            while name and d.textlength(name, font=font) > width:
                name = name[:-1]
        d.text((x+dx, 48+dy), name, fill=1, font=font, anchor="mt")
    def symbol(x, kind, info, width):
        state = info["state"]
        x += dx
        y = 25+dy
        if state == "error":
            d.polygon([(x,y-14),(x-15,y+12),(x+15,y+12)],outline=1)
            d.line((x,y-5,x,y+3),fill=1,width=2)
            d.point((x,y+7),fill=1)
        elif kind == "wifi":
            if state == "connected":
                count = 3
            else:
                count = phase
            for i,r in enumerate((8,16,24)):
                if i < count:
                    d.arc((x-r,y+10-r,x+r,y+10+r),225,315,fill=1,width=2)
            d.ellipse((x-2,y+8,x+2,y+12),fill=1)
        else:
            d.line((x,y-1,x,y+16),fill=1,width=2)
            d.ellipse((x-2,y-3,x+2,y+1),fill=1)
            for i,r in enumerate((9,16,23)):
                if state == "ready" or i < phase:
                    d.arc((x-r,y-r,x+r,y+r),140,220,fill=1,width=2)
                    d.arc((x-r,y-r,x+r,y+r),320,400,fill=1,width=2)
        labels = {"searching":"Searching", "connecting":"Joining",
                  "starting":"Starting", "error":"Error", "disabled":"Off"}
        name = info["ssid"] if state in ("connected","ready") else labels.get(state,"Unknown")
        label(x-dx, name or ("Hotspot" if kind=="ap" else "Wi-Fi"), width)
    if single:
        symbol(64,"ap",status["hotspot"],120)
    else:
        symbol(32,"wifi",status["wifi"],60)
        symbol(96,"ap",status["hotspot"],60)
