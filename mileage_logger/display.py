"""Run with Python 3, lgpio, luma.oled and Pillow installed."""
import argparse
import queue
import threading
import time
from pathlib import Path
from datetime import datetime
from PIL import Image, ImageDraw, ImageFont
from network_display import read_status, draw_network
import lgpio
from luma.core.interface.serial import i2c
from luma.oled.device import ssd1306
from logger import Logger, EVENTS, LABELS, short_date, remaining_time, route_stats, MILEAGE_STATES, b2_reserved, save_interesting_place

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
    from control import serve, apply
    import os
    commands=queue.Queue(maxsize=16)
    control_server=serve(os.environ.get("MILEAGE_CONTROL_SOCKET","/run/mileage-logger/control.sock"),commands)
    screen=ssd1306(i2c(port=args.bus,address=args.address),width=128,height=64)
    font=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",10)
    large=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",25)
    bold=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",15)
    prompt_font=ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",11)
    events=queue.Queue()
    callbacks=[]
    gpio_handle=lgpio.gpiochip_open(0)
    # Keep GPIO callbacks free of database and display work.
    b1_started = None
    b1_can_cancel = False

    b3_started = None
    export_busy = False
    export_started = None
    export_result = None
    export_until = None

    sync_active = False
    next_sync = 0.0
    sync_requested = False
    previous_wifi = None
    sync_events = queue.Queue()
    place_events = queue.Queue()
    place_notice = None
    place_until = 0.0

    def bookmark_worker():
        try:
            save_interesting_place()
            place_events.put('Place saved')
        except Exception:
            place_events.put('Place not saved')

    def begin_export(manual=True):
        nonlocal export_busy, export_started
        nonlocal export_result, export_until

        nonlocal sync_active
        if sync_active:
            if manual:
                export_busy = True
                export_started = time.monotonic()
            return

        sync_active = True
        export_busy = manual
        export_started = None
        export_result = None
        export_until = None

        from export_worker import run_export

        threading.Thread(
            target=run_export,
            args=(args.db, sync_events),
            daemon=True
        ).start()

    def b1_down():
        events.put_nowait(("down",time.monotonic()))
    def b1_up():
        events.put_nowait(("up",time.monotonic()))
    def button_edge(chip, gpio, level, timestamp):
        if level not in (0, 1):
            return
        number = args.buttons.index(gpio) + 1
        if number == 1:
            if level == 0:
                b1_down()
            else:
                b1_up()
        elif number == 3:
            events.put_nowait((
                "b3_down" if level == 0 else "b3_up",
                time.monotonic()
            ))
        elif level == 0:
            events.put_nowait(number)

    try:
        for i, pin in enumerate(args.buttons, 1):
            edges = lgpio.BOTH_EDGES if i in (1, 3) else lgpio.FALLING_EDGE
            lgpio.gpio_claim_alert(
                gpio_handle, pin, edges, lgpio.SET_PULL_UP
            )
            lgpio.gpio_set_debounce_micros(
                gpio_handle, pin, 80000
            )
            callbacks.append(
                lgpio.callback(gpio_handle, pin, edges, button_edge)
            )
    except BaseException:
        for cb in callbacks:
            cb.cancel()
        lgpio.gpiochip_close(gpio_handle)
        logger.close()
        raise


    live_miles = None
    next_poll = 0.0
    next_draw = 0.0
    prompt_since = time.monotonic()

    last_frame = None
    last_input = time.monotonic()
    saver_visible = False
    wake_releases = set()
    network_status = read_status()
    next_network_poll = 0.0

    def draw(message=None):
        nonlocal last_frame, saver_visible
        saver_visible = (not message and logger.state in ("event_3","idle","complete","cancelled") and b1_started is None and b3_started is None and not export_busy and not wake_releases and time.monotonic()-last_input >= 5)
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
        elif place_notice and time.monotonic() < place_until and not export_busy and not b2_reserved(state):
            centre(24,place_notice,prompt_font)
        elif b3_started is not None and not export_busy:
            elapsed = max(0,min(3,time.monotonic()-b3_started))
            centre(8,"Hold to export",prompt_font)
            d.rectangle((8,30,119,43),outline=1)
            filled = int(108*elapsed/3)
            if filled:
                d.rectangle((10,32,9+filled,41),fill=1)
            centre(51,"Release to abort")

        elif export_busy:
            if export_until is not None:
                messages = {
                    "success": ["Successfully", "exported"],
                    "empty": ["Nothing to", "export"],
                    "offline": ["No internet"],
                    "failed": ["Export failed"],
                    "configuration_error": ["Export not", "configured"]
                }
                lines = messages.get(
                    export_result, ["Export failed"]
                )
                for i, text in enumerate(lines):
                    centre(
                        24 if len(lines) == 1 else 14+i*20,
                        text, bold
                    )
            elif export_started is not None:
                centre(10, "Exporting", bold)
                d.rectangle((8,34,119,47),outline=1)
                elapsed = time.monotonic()-export_started
                filled = int(108*min(1,elapsed/3))
                if filled:
                    d.rectangle(
                        (10,36,9+filled,45),fill=1
                    )
            else:
                centre(24,"Checking internet",prompt_font)

        elif (b1_started is not None
              and b1_can_cancel
              and time.monotonic()-b1_started >= 0.5):
            elapsed=max(0,min(3,time.monotonic()-b1_started))
            centre(8,"Hold to cancel",prompt_font)
            d.rectangle((8,30,119,43),outline=1)
            filled=int(108*elapsed/3)
            if filled:
                d.rectangle((10,32,9+filled,41),fill=1)
            centre(51,"Release to abort")
        elif saver_visible and state in ("idle","complete","cancelled"):
            draw_network(d, font, network_status, time.monotonic())
        elif saver_visible:
            stops,miles,minutes=route_stats(r,logger.clock(),live_miles)
            # Shift the entire layout by one pixel, within safe margins.
            offset=int(time.monotonic()//60)%2
            d.text((64,1+offset),"Stops left" if "delivery_stops" in r else "Expected stops left",font=font,fill=1,anchor="mt")
            d.text((64,13+offset),str(stops) if stops is not None else "--",font=large,fill=1,anchor="mt")
            d.line((3,39+offset,124,39+offset),fill=1)
            d.line((64,44+offset,64,61+offset),fill=1)
            for x,label,value in (
                (32,"Miles done",str(miles) if miles is not None else "--"),
                (96,"Time left",f"{minutes//60:02d}:{minutes%60:02d}" if minutes is not None else "--:--")
            ):
                d.text((x,43+offset),label,font=font,fill=1,anchor="mt")
                d.text((x,53+offset),value,font=font,fill=1,anchor="mt")
        elif state in ("stop_count","route_question","route_duration"):
            if state=="route_question":
                centre(12,"Actual route time",prompt_font)
                centre(27,"different?",prompt_font)
                d.rectangle((3,48,59,62),fill=1)
                d.rectangle((68,48,124,62),fill=1)
                d.text((31,49),"B2 No",font=prompt_font,fill=0,anchor="mt")
                d.text((96,49),"B3 Yes",font=prompt_font,fill=0,anchor="mt")
            else:
                d.rectangle((0,0,127,13),fill=1)
                title="Number of stops" if state=="stop_count" else "Route duration"
                d.text((64,1),title,font=prompt_font,fill=0,anchor="mt")
                if state=="stop_count":
                    centre(19,str(r["stop_count_selection"]),large)
                    line(52,"-1")
                    right(52,"+1")
                else:
                    minutes=r["route_duration_selection"]
                    centre(19,f"{minutes//60:02d}:{minutes%60:02d}",large)
                    line(52,"-15m")
                    right(52,"+15m")
                centre(52,"Confirm")
        elif state in ("idle","complete","cancelled"):
            d.rectangle((0,0,127,13),fill=1)
            d.text((64,1),"Start session",
                   font=prompt_font,fill=0,anchor="mt")
            line(19,"Immediately logs:")
            line(33,"• Session date")
            line(46,"• Session start time")
        else:
            line(0,short_date(r["shift_date"]))
            start_miles=r.get("mileage_start")
            right(0,str(live_miles) if live_miles is not None else "------")
            current=live_miles
            delta=current-start_miles if start_miles is not None and current is not None and current>=start_miles else None
            right(12,"+"+str(delta) if delta is not None else "+--")
            if state in ("await_logging","queued"):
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
                prompt(50,"Log "+LABELS[index] if index!=3 else "Log stop" if "delivery_stops" in r else "Log last delivery")
        frame = img.tobytes()
        if frame != last_frame:
            screen.display(img)
            if last_frame is None:
                print("OLED first frame transmitted", flush=True)
            last_frame = frame

    try:
        draw()
        while True:
            for _ in range(4):
                try: request,reply=commands.get_nowait()
                except queue.Empty: break
                old_state=logger.state
                try: result=apply(logger,request)
                except Exception as e: result={"error":str(e)}
                reply.put_nowait(result)
                if logger.state!=old_state:
                    prompt_since=last_input=time.monotonic()
                    if logger.state=="complete":
                        sync_requested=sync_active
                        next_sync=0.0
            # Automatic exports never occupy the OLED or consume button events.
            while True:
                try:
                    kind, value = sync_events.get_nowait()
                except queue.Empty:
                    break
                if kind == "export_started" and export_busy:
                    export_started = time.monotonic()
                elif kind == "export_result":
                    sync_active = False
                    next_sync = 0.0 if sync_requested else time.monotonic() + 300
                    sync_requested = False
                    if export_busy:
                        export_result = value
                    print("Mileage sync:", value, flush=True)
            if not sync_active and not export_busy and time.monotonic() >= next_sync:
                begin_export(manual=False)
            try:
                n=events.get(timeout=.05)
            except queue.Empty:
                n=None
            if isinstance(n, tuple) and n[0] in (
                "export_started", "export_result"
            ):
                kind, value = n
                if export_busy:
                    if kind == "export_started":
                        export_started = time.monotonic()
                    else:
                        export_result = value
                n = None

            # B2 is a bookmark shortcut unless the mileage UI needs it.
            # Handle before screensaver wake and export event suppression.
            if n == 2 and (export_busy or not b2_reserved(logger.state)):
                threading.Thread(target=bookmark_worker, daemon=True).start()
                n = None
                last_input = time.monotonic()
            while True:
                try:
                    place_notice = place_events.get_nowait()
                except queue.Empty:
                    break
                place_until = time.monotonic() + 2
                print(place_notice, flush=True)
            if export_busy:
                stamp = time.monotonic()

                if export_result is not None:
                    if export_started is None or stamp-export_started >= 3:
                        if export_until is None:
                            export_until = stamp+2

                if export_until is not None and stamp >= export_until:
                    export_busy = False
                    export_started = None
                    export_result = None
                    export_until = None
                    b3_started = None
                    b1_started = None
                    b1_can_cancel = False

                draw()
                continue

            # Consume the whole wake gesture, including its release edge.
            if n is not None:
                edge=n[0] if isinstance(n,tuple) else None
                if edge in wake_releases:
                    wake_releases.remove(edge)
                    last_input=time.monotonic()
                    n=None
                elif n==2 or edge in ("down","b3_down"):
                    last_input=time.monotonic()
                    if saver_visible or wake_releases:
                        if edge=="down":
                            wake_releases.add("up")
                        elif edge=="b3_down":
                            wake_releases.add("b3_up")
                        n=None
                        saver_visible=False
                        draw()
                elif edge in ("up","b3_up"):
                    last_input=time.monotonic()
            if isinstance(n, tuple) and n[0] in (
                "b3_down", "b3_up"
            ):
                edge, stamp = n
                n = None

                if edge == "b3_down":
                    if logger.state in (
                        "idle", "complete", "cancelled"
                    ):
                        b3_started = stamp
                    else:
                        n = 3
                else:
                    if b3_started is not None:
                        if stamp-b3_started >= 3:
                            if logger.state in (
                                "idle", "complete", "cancelled"
                            ):
                                begin_export()
                    b3_started = None

            if b3_started is not None:
                if logger.state not in (
                    "idle", "complete", "cancelled"
                ):
                    b3_started = None
                elif time.monotonic()-b3_started >= 3:
                    b3_started = None
                    begin_export()

            if export_busy:
                b1_started = None
                b1_can_cancel = False
                draw()
                continue

            if isinstance(n,tuple):
                edge,stamp=n
                n=None
                if edge=="down":
                    b1_started=stamp
                    b1_can_cancel=logger.state not in ("idle","complete","cancelled")
                elif b1_started is not None:
                    elapsed=stamp-b1_started
                    if b1_can_cancel and elapsed>=3:
                        n="cancel"
                    elif elapsed<.5:
                        n=1
                    b1_started=None
                    b1_can_cancel=False
                    draw()
            # Trigger at the deadline while held, not on release.
            if b1_started is not None:
                if b1_can_cancel and time.monotonic()-b1_started>=3:
                    b1_started=None
                    b1_can_cancel=False
                    n="cancel"
                else:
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
                        last_input=prompt_since
                    if result=="started":
                        live_miles=None
                        next_poll=0.0
                    if logger.state=="complete" and old_state!="complete":
                        sync_requested = sync_active
                        next_sync = 0.0
                        draw(["Session ended","and logged"])
                        time.sleep(3)
                        while not events.empty(): events.get_nowait()
                    draw()
                except Exception as e:
                    draw(["Not recorded",str(e)[:20],"Try again"])
                    time.sleep(1.5)
                    while not events.empty(): events.get_nowait()
                    draw()
            if b1_started is None and time.monotonic()>=next_poll:
                if logger.state in MILEAGE_STATES:
                    old_state=logger.state
                    try: live_miles=logger.poll_mileage()
                    except Exception: live_miles=None
                    if old_state!="complete" and logger.state=="complete":
                        sync_requested = sync_active
                        next_sync = 0.0
                        draw(["Session ended","and logged"])
                        time.sleep(3)
                        while not events.empty(): events.get_nowait()
                        draw()
                elif logger.state not in ("idle","complete","cancelled"):
                    try:
                        live_miles=logger.mileage()
                    except Exception:
                        live_miles=None
                next_poll=time.monotonic()+2
            if time.monotonic() >= next_network_poll:
                network_status = read_status()
                connected = network_status["wifi"]["state"] == "connected"
                if connected and previous_wifi is False:
                    sync_requested = sync_active
                    next_sync = 0.0
                previous_wifi = connected
                next_network_poll = time.monotonic() + 1
            if time.monotonic()>=next_draw:
                draw()
                next_draw=time.monotonic()+(.05 if b3_started is not None else .1 if b1_started is not None and b1_can_cancel else .2)
    finally:
        control_server.shutdown()
        control_server.server_close()
        for cb in callbacks:
            cb.cancel()
        lgpio.gpiochip_close(gpio_handle)
        logger.close()

if __name__=="__main__":
    main()
