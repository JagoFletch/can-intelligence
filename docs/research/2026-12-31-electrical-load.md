# Electrical load investigation — 31 December 2026

Vehicle: UK 2014 Transit V363 Euro 5. HS can0 500 kbit/s; MS can1 125 kbit/s. All observations provisional; do not register as verified dashboard signals or automatically replay requests.

## Evidence
Ignition II, engine off, 10 seconds per stage, 5 seconds to change controls. Baseline (accessories off), dipped headlights, headlights + maximum cabin blower, recovery (both off). Raw files on Pi /tmp/battery-{ignition-on,load1,load2,recovery}.log; counts 20830,20887,20816,20901 (83434 total). /tmp is volatile. Values below are stage medians; bytes are one-based.

| Bus | ID | Field | Baseline | Lights | Blower | Recovery | Hypothesis |
|---|---|---|---:|---:|---:|---:|---|
| HS | 350 | B3–4 BE | 986 | 423 | 423 | 985 | Likely illumination level |
| MS | 210 | B7–8 BE | 986 | 427 | 423 | 977 | Likely mirror of HS 350 |
| MS | 210 | B5–6 BE | 930 | 181 | 175 | 918 | Related illumination candidate |
| MS | 1F1 | B1 | 112 | 240 | 240 | 112 | Headlight-correlated bit 0x80 |
| HS | 494 | B1 | 180 | 52 | 52 | 180 | Headlight-correlated bit 0x80 |
| HS | 494 | B3 | 16 | 24 | 24 | 16 | Headlight-correlated bit 0x08 |
| MS | 09C | B3 | 255 | 223 | 223 | 255 | Headlight-correlated bit 0x20 |
| MS | 0B9 | B1 | 0 | 24 | 24 | 0 | Headlight-correlated bits 0x18 |
| MS | 501 | B3 | 128 | 144 | 144 | 128 | Headlight-correlated bit 0x10 |
| HS | 264 | B3 | 4 | 7 | 7 | 4 | Headlight-correlated bits 0x03 |
| MS | 323 | B2 | 146 | 147 | 147 | 146 | Headlight-correlated bit 0x01 |
| MS | 321 | B5 | 33 | 33 | 32 | 33 | Blower-associated weak candidate; baseline alternates 32/33 |
| HS | 253 | B4 | 4 | 5 | 4 | 4 | Transient/confounded |
| HS | 339 | B6 | 33 | 33 | 32.5 | 33 | Weak blower-associated candidate |
| HS/MS | 405 | B7–8 LE | 0 | 0 | 6179 | 0 | Mirrored blower-associated candidate; noisy, mixed bytes possible |
| HS/MS | 405 | B8 | 0 | 0 | 24 | 0 | Blower-associated candidate |
| MS | 320 | B1/B2/B3 | 183/160/221 | 183/160/221 | 111/96/203 | 183/160/221 | Blower-associated flags or data |
| MS | 0F1 | B1/B7 | 161/88 | 161/88 | 97/24 | 161/88 | Blower-associated bit 0x40 in both |
| HS | 40A | B1/B8 | 193/1 | 193/1 | 255/8 | 193/0 | Noisy/confounded |
| MS | 466 | B3–4 BE | 40555 | 55915 | 9835 | 25195 | Previously observed rolling counter; deprioritise |

Representative payloads: HS 350 baseline 002403DA4117637C, lights 002401A74117637C; MS 210 baseline 0000000003A203DA, blower 0000000000AF01A7. The matching field and lack of blower response favour illumination rather than electrical current; confirm independently with dimmer/headlight tests.

## Battery diagnostics
External lead: BCM request 726, assumed response 72E, DID 4028 (SoC), 402A (voltage), 402B (current), newer Transit profile https://github.com/anthonysecco/WiCAN-Ford-Transit/blob/main/PIDs.md. Compatibility unverified. Existing catalogue: 4027 positive (redacted), 402A/B negative 7F2222; response CAN IDs not established from USB. Manual HS queries 4027–402B yielded no response on 72E even with application stopped; error-warning/passive event counters increased. No further active tests until transport issue understood. No battery measurement confirmed.

## Next tests
Passive baseline, crank and running capture with independent voltage reference if available; repeat blower-only test at different speeds with engine running if needed. Do not infer state of charge from immediate voltage changes. Preserve raw captures privately; use these candidates as research hypotheses, not confirmed definitions. 
