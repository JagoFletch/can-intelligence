# Vehicle sleep investigation — 31 December 2026

UK 2014 Transit V363 Euro 5; can0 HS 500 kbit/s, can1 MS 125 kbit/s, both verified listen-only. Five-minute passive test, ignition off, operator instructed to close and lock van. Times relative to test start, not independently measured ignition-off or locking time. No raw payloads retained by this test; summary at $HOME/battery-sleep-test.txt.

| Interval ending (s) | HS frames | MS frames | Active bus/ID pairs |
|---:|---:|---:|---:|
|30|26741|8449|67|
|60|27626|0|24|
|90|27627|0|24|
|120|27628|0|24|
|150|27627|0|24|
|180|27631|0|24|
|210|17209|0|25|
|240|0|0|0|
|270|0|0|0|
|300|0|0|0|

Total 190538 frames. MS candidate IDs last observed ~15.2–15.4s; HS candidates ~201–203s. No observed traffic on either bus during final three 30-second intervals. This establishes observed silence, not definitive proof of ECU sleep or absence of periodic overnight wakeups.

| Bus | ID | Frames | Last seen (s) |
|---|---|---:|---:|
|HS|117|13333|201|
|HS|264|9953|203|
|HS|339|8000|201|
|HS|350|2845|203|
|HS|405|799|203|
|HS|494|4978|203|
|MS|1EA|321|15.4|
|MS|210|217|15.3|
|MS|321|289|15.4|
|MS|323|321|15.4|
|MS|405|58|15.2|

## Research implications
Prioritise ignition-off transition and next ignition-on comparison, rather than leaving the Pi drawing starter battery power all night. If overnight wakeup investigation is later justified, establish independent power or verified safe power budget/cutoff, keep interfaces listen-only, use aggregate activity counts and strictly bounded candidate sampling; never persist every raw change of unknown high-frequency counters. No battery SoC signal confirmed. Preserve pre-sleep/next-wake snapshots and actual frame timestamps, not merely capture lifecycle durations. No runtime changes authorised by these observations.

## Shutdown payload capture and external cross-reference
Operator reports stereo remains powered for several minutes after ignition-off and locking. Retained accessory power/infotainment is a confounder, not established cause of HS activity. New passive capture $HOME/battery-shutdown.log: 307062 frames, ~14 MB, nominal ignition-off prompt 30s after capture start; actual transition not independently timestamped. Preserve file privately. Catalogue at feature/ai-bridge: PCM 7E0 F442 positive 62F442304B (12.363 V using standard PID 42 millivolt scaling); BCM 726 F442 NRC31; 4027 positive redacted; 4028/4029 absent; 402A/B NRC22. Diagnostic response headers not independently established. Newer Transit WiCAN PIDs https://github.com/anthonysecco/WiCAN-Ford-Transit/blob/main/PIDs.md confirms 4028 SoC, 402A voltage, 402B current for that profile only. Ford 2019 Transit workshop description of networked illumination supports mirrored dimming hypothesis conceptually, not exact IDs. Searches for exact candidate IDs did not establish reliable matching definitions for 2014 Euro 5. Next: per-window counts and modal payloads for every surviving ID, compare pre-off, early-off and final active windows; prioritise persistent slow-changing fields, exclude known counters and retained accessory status. No confirmed battery SoC.
