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

## Shutdown payload analysis
HS 444 B6/B7 modal values 69/89 ignition-on and early-off, 68/88 after two minutes; B8 changes 0x98 to 0x18 at ignition-off. Possible battery condition or temperature pair; no semantic confirmation. Common sequence 03 80 4B in HS 342 B6–8, HS 405 B6–8, MS 294 B2–4, MS 3AB B6–8. HS/MS 405 has numerous distinct payloads per window, so investigate multiplexing and matching time-aligned samples; 0x4B=75 is not evidence of percentage on its own. HS 494 B7/B8 advances 01D6 to 0206 across shutdown windows, supporting a combined counter rather than B8 alone; B6 remains 0x80. HS 350 B3–4 and MS 210 B7–8 both become zero after ignition-off, further supporting illumination hypothesis. HS 264 B8 and MS 1EA B6 both remain 0x4E (known fuel candidate). HS 117 entire payload unchanged throughout shutdown, further weakening current hypothesis. MS 09C B2 declines 89 to 88; MS 201 B7–8 increments; MS 466 known counter; preserve as alternative candidates only. Latest capture HS last activity ~198.1s, MS ~284.5s with intermittent activity in intermediate windows. Unlike prior sleep test MS does not remain silent; timing relative to capture start, not exact ignition-off/lock event. Do not infer stereo causation without reference event. Next compare targeted fields from historical indexed samples and actual FORScan labels/values, including existing discovery registry, before further vehicle tests. No verified battery SoC.
