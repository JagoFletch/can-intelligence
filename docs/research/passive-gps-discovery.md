# Passive GPS discovery — 30 December 2026

Vehicle: 2014 UK Euro 5 Transit Mk8. MS-CAN (can1, 125 kbit/s).

| ID | Published Ford CGEA 1.2 definition | Local evidence |
|---|---|---|
| 0x465 | GPS_Data_Nav_1 | Latitude degrees and minutes corroborated against independently supplied journey endpoints; exact fractional and longitude decoding pending. B2 upper six bits are latitude minutes, not fuel level. |
| 0x466 | GPS_Data_Nav_2 | B1 >> 3 changed from 12 to 13 at 13:00 UTC, corroborating hour field. Remaining date/time/compass fields pending. |
| 0x467 | GPS_Data_Nav_3 | Observed on bus; altitude, speed, heading and satellite fields remain unverified locally. |

Reference: https://github.com/elm-config/elmconfig-module-configuration/blob/main/opendbc/dbc/ford_cgea1_2_bodycan_2011.dbc

Evidence: six-mile passive drive, 30 December 2026. Raw capture remains locally at `/home/mileage/fuel-temp-drive.log`; no coordinates or raw frames included in this repository record. Preserve capture for offline decoder validation. Do not treat unverified fields as confirmed or enable location logging/export by default.

Fuel investigation: MS-CAN 0x320 observed, a fuel-related ID listed by https://github.com/InkyMonster/Ford-Focus-LW-instrument-Cluster-CANbus- ; exact field not published there and Transit applicability remains unverified.
