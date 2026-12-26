"""Run with Python 3, gpiozero, luma.oled and Pillow installed."""
import argparse
import queue
import time
from pathlib import Path
from datetime import datetime
from PIL import Image, ImageDraw, ImageFont
from gpiozero import Button
from luma.core.interface.serial import i2c
from luma.oled.device import ssd1306
from logger import Logger, EVENTS, LABELS, short_date, remaining_time

def display_time(value):
    if not value:
        return "--:--"
    return value if len(value)==5 else datetime.fromisoformat(value).strftime("%H:%M")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--db",required=True)
    p.add_argument("--buttons",nargs=3,type=int,required=True,metavar=("B1","B2","B3"))
    p.add_argument("--address",type=lambda s:int(s,0),default=0x3c)
    p.add_argument("--bus",type=int,default=1)
    args=p.parse_args()
    if len(set(args.buttons))!=3 or set(args.buttons)&{2,3,26}:
        p.error("Use distinct GPIOs; GPIO2/3 are reserved for I2C and GPIO26 for mode selection")
    Path(args.db).parent.mkdir(parents=True,exist_ok=True)
    logger=Logger(args.db)
    screen=ssd1306(i2c(port=args.bus,address=args.address),width=128,height=64)
    font=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",10)
    large=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",25)
    events=queue.Queue()
    buttons=[]
    for i,pin in enumerate(args.buttons,1):
        b=Button(pin,pull_up=True,bounce_time=.08)
        b.when_pressed=lambda n=i:events.put_nowait(n)
        buttons.append(b)

    live_miles = None
    next_poll = 0.0

    def draw(message=None):
        img=Image.new("1",(128,64))
        d=ImageDraw.Draw(img)
        def line(y,s): d.text((0,y),s,font=font,fill=1,anchor="lt")
        def right(y,s): d.text((127,y),s,font=font,fill=1,anchor="rt")
        def centre(y,s,f=font): d.text((64,y),s,font=f,fill=1,anchor="mt")
        r=logger.record
        state=logger.state
        if message:
            for i,s in enumerate(message):
                centre(12+i*12,s)
        elif state=="idle":
            centre(16,"Mileage logger")
            centre(36,"Ready")
        else:
            line(0,short_date(r["shift_date"]))
            right(0,str(r["mileage_start"]))
            current=r.get("end_mileage") if state=="complete" else live_miles
            delta=current-r["mileage_start"] if current is not None and current>=r["mileage_start"] else None
            right(12,"+"+str(delta) if delta is not None else "+--")
            if state.startswith(("start_","end_")):
                kind,phase=state.split("_")
                centre(25,"Select "+kind+" time")
                centre(37,display_time(r["selection"]),large)
                if phase=="hour": d.line((26,62,55,62),fill=1,width=2)
                elif phase=="minute": d.line((73,62,102,62),fill=1,width=2)
            else:
                line(12,display_time(r.get("shift_start_time"))+"-"+display_time(r.get("shift_end_time")))
                if state=="complete":
                    centre(26,"Shift saved")
                    line(40,"Last "+display_time(r[EVENTS[3]]))
                    line(52,"End "+str(r["end_mileage"]))
                else:
                    centre(26,remaining_time(r,logger.clock()),large)
                    index=int(state.split("_")[1])
                    if index:
                        line(52,LABELS[index-1]+" "+display_time(r[EVENTS[index-1]]))
                    else:
                        centre(52,"Cage scan")
        screen.display(img)

    try:
        draw()
        while True:
            try:
                n=events.get(timeout=.25)
            except queue.Empty:
                n=None
            if n is not None:
                try:
                    result=logger.press(n)
                    if result=="started":
                        live_miles=logger.record["mileage_start"]
                        draw(["Logging session","started"])
                        time.sleep(1.5)
                        while not events.empty(): events.get_nowait()
                    draw()
                except Exception as e:
                    draw(["Not recorded",str(e)[:20],"Try again"])
                    time.sleep(1.5)
                    while not events.empty(): events.get_nowait()
                    draw()
            if time.monotonic()>=next_poll:
                if logger.state not in ("idle","complete"):
                    try: live_miles=logger.mileage()
                    except Exception: live_miles=None
                next_poll=time.monotonic()+2
                draw()
    finally:
        for b in buttons:b.close()
        logger.close()

if __name__=="__main__":
    main()
