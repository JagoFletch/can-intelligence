# Battery crank investigation — 2026-12-31

UK 2014 Transit V363. Passive dual bus capture /tmp/battery-crank.log, 82891 frames over approximately 40 seconds. Nominal start prompt 10s, stop prompt 30s; operator reports late shutdown. Determine actual engine state before interpreting windows. Baseline median 2–9s, crank minimum 10–15s, running median 17–29s, nominal stopped median 33–39s.

| Bus | ID | Field (one-based) | Baseline | Crank min | Running | Nominal stopped | Hypothesis |
|---|---|---|---:|---:|---:|---:|---|
| HS | 010 | B2 U8 | 126 | 0 | 130.5 | 124 | Possible voltage x0.1 V; zero potentially invalid |
| HS | 117 | B5–6 U16BE | 32753 | 32656 | 32815 | 32806 | Possible offset binary current, midpoint 32768 unverified |
| MS | 0F1 | B6–7 U16BE | 36376 | 36120 | 36444 | 36380 | Secondary candidate, overlaps blower-associated bits |
| HS | 40A | B6 U8 | 8 | 0 | 12 | 6 | Confounded, low resolution |
| HS/MS | 405 | B2 U8 | 95 | 0 | 95.5 | 86 | Secondary, previously blower-associated |

No confirmed battery voltage, current or state of charge. Investigate full per-second series, actual engine RPM reference, nonzero minima and independent voltage/current measurements. Preserve raw capture outside /tmp. Do not publish candidates as verified widget definitions or transmit CAN requests based on these hypotheses.

## Per-second refinement
HS 010 B2 varies from 0 to 254 even during stable ignition-on, and roughly 9 to 252 during running; reject simple direct U8 x0.1 V interpretation, retain only as unresolved packed/multiplexed field. HS 117 B5–6 BE minus 32768: constant -15 seconds 0–11, minimum -112 at 12s, median +284 at 13s (max +410), -1 at 14s, +51 at 15s, approximately +50 through 21s, gradually falling to +34 at 37s. At 38s median +42, at 39s median -121 with range -225 to +474. Shutdown was late, likely near end of capture; no settled post-stop baseline. Battery current hypothesis remains provisional; torque/other engine measurements and overlapping bitfields must be ruled out. MS 0F1 B6–7 median 36376/36440 before start, 36444 while running, overlapping known accessory flags. Next: examine HS 117 complete payloads and per-stage distributions in existing four accessory captures, then compare engine-running loads against independent current/voltage reference if feasible. Do not label as amperes or confirmed discovery.

## Accessory-load cross-check
HS 117 B5–6 BE minus 32768: 666 frames per 10-second stage (~66.6 Hz). Baseline -16 throughout (F9 A4 80 2E 7F F0 80 2E); lights median -16 (605 frames -16, 61 -15); lights+blower median -15 (454 frames -15, 212 -16); recovery -15 throughout. No substantial load-dependent response or recovery. Downgrade battery current hypothesis; engine-management/torque-related data is an alternative, unverified. Do not decode as amperes. Next screen stable physically plausible voltage fields across baseline and running windows without requiring shutdown or crank drop; consider packed fields and independent measurements.

## Physically plausible voltage screen
HS 494 B6 U8 x0.1 V: ignition-on median 12.8, running median 13.3, range 12.8–13.3, median absolute deviation sum zero. The only other matches were overlapping B5–6 LE and B6–7 BE x1/2560, not independent evidence. Candidate may represent measured voltage, requested alternator voltage or unrelated state; unusually stable values warrant caution. Inspect complete payloads and transitions including crank and accessory tests; compare with independent battery terminal voltage or FORScan. Prior HS 494 B1/B3 lighting correlations remain provisional. No confirmed battery SoC or voltage widget.
