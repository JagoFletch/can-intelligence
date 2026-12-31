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
