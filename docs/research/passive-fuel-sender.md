# Provisional passive fuel sender

- HS-CAN can0 500 kbit/s: standard ID 0x264, byte 8 (index 7).
- MS-CAN can1 125 kbit/s: standard ID 0x1EA, byte 6 (index 5).
- Independent 8-bit raw field, both networks closely matched throughout the 2026-12-30 journey (78–85, ending 80).
- Historical 2026-12-11 refuelling 28.46 L: raw 35 before and 175 after (intervening driving possible).
- Historical 2026-12-15 refuelling 11.20 L: raw approximately 31 before and 71 on 2026-12-16.
- Historical 2026-12-22 refuelling 11.59 L: sample means 3.22 before, 77.74 after and 76.86 later on HS-CAN; MS-CAN means 3.19, 77.78 and 76.87.
- Historical simultaneous captures repeatedly agree, including raw 142, 141, 123, 94, 98 and 79.
- PCM diagnostic F42F returned 0x5C (36.08% using standard OBD scaling); no simultaneous passive observation has been established.

Evidence supports a fuel-related field, but physical quantity, transfer function, valid range and reserved codes remain unverified. Do not interpret raw as litres, percent, or distance to empty. Zero is an observed raw value, not an established empty-tank indication. Earlier candidate fields in 0x323, 0x494 and 0x0B9 were deprioritised.

The live catalogue exposes fuel_sender_raw with HS primary, MS fallback and five-second expiry. No CAN transmission is required. Future calibration should record settled raw values, dashboard level, exact litres and mileage before/after refuelling. The eventual independent range model must not use Ford's calculated distance to empty.
