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
from logger import Logger, EVENTS, LABELS

def display_time(value, exact=False):
    return datetime.fromisoformat(value).strftime("%H:%M:%S" if exact else "%H:%M") if value else "--:--"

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

    def draw(message=None):
        img=Image.new("1",(128,64))
        d=ImageDraw.Draw(img)
        def line(y,s): d.text((0,y),s,font=font,fill=1)
        r=logger.record
        state=logger.state
        if message:
            for i,s in enumerate(message):
                line(12+i*12,s)
        elif state=="idle":
            line(12,"Mileage logger");line(36,"B1: start shift")
        elif state.startswith(("start_","end_")):
            kind,phase=state.split("_")
            line(0,r["shift_date"]+"  "+str(r["mileage_start"])+"mi")
            # Long mileage/date may exceed one line, so keep them on separate rows.
            d.rectangle((0,0,127,12),fill=0)
            line(0,r["shift_date"])
            line(11,"Start "+str(r["mileage_start"])+" mi")
            line(22,"Select "+kind+" time")
            d.text((22,34),display_time(r["selection"]),font=large,fill=1)
            if phase=="hour": d.line((22,62,52,62),fill=1,width=2)
            elif phase=="minute": d.line((68,62,98,62),fill=1,width=2)
        else:
            line(0,r["shift_date"])
            line(11,display_time(r.get("shift_start_time"))+" - "+display_time(r.get("shift_end_time")))
            if state=="complete":
                line(22,"Last "+display_time(r[EVENTS[3]],True))
                line(33,"End "+str(r["end_mileage"])+" mi")
                line(44,"Shift saved")
                line(54,"B1: new shift")
            else:
                index=int(state.split("_")[1])
                line(22,"Start "+str(r["mileage_start"])+" mi")
                if index:
                    line(33,LABELS[index-1])
                    line(44,display_time(r[EVENTS[index-1]],True))
                line(54,"B1: "+LABELS[index])
        screen.display(img)

    try:
        draw()
        while True:
            n=events.get()
            try:
                result=logger.press(n)
                if result=="started":
                    draw(["Logging session","started"])
                    time.sleep(1.5)
                    while not events.empty(): events.get_nowait()
                draw()
            except Exception as e:
                draw(["Not recorded",str(e)[:20],"Try again"])
                time.sleep(1.5)
                while not events.empty(): events.get_nowait()
                draw()
    finally:
        for b in buttons:b.close()
        logger.close()

if __name__=="__main__":
    main()
