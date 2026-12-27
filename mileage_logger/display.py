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
    bold=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",15)
    prompt_font=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",11)
    events=queue.Queue()
    buttons=[]
    # B1 is classified on release, so a long press cannot also log an event.
    b1_started = None
    def b1_down():
        nonlocal b1_started
        b1_started = time.monotonic()
    def b1_up():
        nonlocal b1_started
        if b1_started is not None:
            elapsed = time.monotonic()-b1_started
            b1_started = None
            events.put_nowait("cancel" if elapsed>=3 else 1)
    for i,pin in enumerate(args.buttons,1):
        b=Button(pin,pull_up=True,bounce_time=.08)
        if i==1:
            b.when_pressed=b1_down
            b.when_released=b1_up
        else:
            b.when_pressed=lambda n=i:events.put_nowait(n)
        buttons.append(b)

    live_miles = None
    next_poll = 0.0
    next_draw = 0.0
    prompt_since = time.monotonic()

    def draw(message=None):
        img=Image.new("1",(128,64))
        d=ImageDraw.Draw(img)
        def line(y,s): d.text((0,y),s,font=font,fill=1,anchor="lt")
        def right(y,s): d.text((127,y),s,font=font,fill=1,anchor="rt")
        def centre(y,s,f=font): d.text((64,y),s,font=f,fill=1,anchor="mt")
        def prompt(y,s):
            inverted=int((time.monotonic()-prompt_since)*2)%2==0
            if inverted:
                d.rectangle((0,y,127,min(y+13,63)),fill=1)
            d.text((64,y+1),s,font=prompt_font,fill=0 if inverted else 1,anchor="mt")
        r=logger.record
        state=logger.state
        if message:
            for i,s in enumerate(message):
                centre(12+i*12,s)
        elif state in ("idle","complete","cancelled"):
            centre(14,"Press to begin",bold)
            centre(34,"a session",bold)
        else:
            line(0,short_date(r["shift_date"]))
            start_miles=r.get("mileage_start")
            right(0,str(start_miles) if start_miles is not None else "------")
            current=live_miles
            delta=current-start_miles if start_miles is not None and current is not None and current>=start_miles else None
            right(12,"+"+str(delta) if delta is not None else "+--")
            if state=="await_logging":
                prompt(50,"Start logging")
            elif state.startswith(("start_","end_")):
                kind,phase=state.split("_")
                # Leave a dedicated bottom row for the instruction.
                centre(23,display_time(r["selection"]),large)
                if phase=="hour": d.line((26,47,55,47),fill=1,width=2)
                elif phase=="minute": d.line((73,47,102,47),fill=1,width=2)
                prompt(50,"Select "+kind+" time")
            elif state=="finishing":
                line(12,display_time(r.get("shift_start_time"))+"-"+display_time(r.get("shift_end_time")))
                centre(28,"Saving mileage",prompt_font)
                prompt(50,"Waiting for mileage")
            else:
                line(12,display_time(r.get("shift_start_time"))+"-"+display_time(r.get("shift_end_time")))
                stamp=logger.clock()
                # Unlabelled countdown: pre-start and in-shift timing still
                # switch automatically in remaining_time().
                centre(23,remaining_time(r,stamp),large)
                index=int(state.split("_")[1])
                prompt(50,"Log "+LABELS[index] if index!=3 else "Log last delivery")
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
                    old_state=logger.state
                    if n=="cancel":
                        if logger.cancel():
                            live_miles=None
                            draw(["Session cancelled"])
                            time.sleep(2)
                            while not events.empty(): events.get_nowait()
                        result=None
                    else:
                        result=logger.press(n)
                    if logger.state!=old_state:
                        prompt_since=time.monotonic()
                    if result=="started":
                        live_miles=None
                        draw(["Logging session","started"])
                        time.sleep(1.5)
                        while not events.empty(): events.get_nowait()
                    if logger.state=="complete" and old_state!="complete":
                        draw(["Session ended","and logged"])
                        time.sleep(3)
                        while not events.empty(): events.get_nowait()
                    draw()
                except Exception as e:
                    draw(["Not recorded",str(e)[:20],"Try again"])
                    time.sleep(1.5)
                    while not events.empty(): events.get_nowait()
                    draw()
            if time.monotonic()>=next_poll:
                if logger.state in ("event_2","event_3","finishing"):
                    old_state=logger.state
                    try: live_miles=logger.poll_mileage()
                    except Exception: live_miles=None
                    if old_state!="complete" and logger.state=="complete":
                        draw(["Session ended","and logged"])
                        time.sleep(3)
                        while not events.empty(): events.get_nowait()
                        draw()
                next_poll=time.monotonic()+2
            if time.monotonic()>=next_draw:
                draw()
                next_draw=time.monotonic()+.2
    finally:
        for b in buttons:b.close()
        logger.close()

if __name__=="__main__":
    main()
