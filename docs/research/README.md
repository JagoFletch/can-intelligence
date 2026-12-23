# Vehicle diagnostic research — preserve during repository clean-up

Research-only material; not required by the Raspberry Pi runtime. Do not delete merely because no application code references it.

## Transit diagnostic catalogue

`Transit_diagnostic_catalogue.csv` records 733 UDS ReadDataByIdentifier transactions extracted from the 23 December 2026 FORScan/vLinker FS USB capture `Transit_Initial_connection(2).pcapng`, for a UK 2014 Transit V363 2.2 TDCi. Request addresses are recorded; response CAN headers were not independently established from the serial output. Repeated transactions are intentional. Positive responses establish a returned payload, not necessarily its semantic meaning.

400 positive response payloads outside DD01, 61BB and F4xx were conservatively redacted pending privacy review. Keep the original CSV and PCAPNG separately in private storage; the repository copy is not a lossless archive.

## Priority research

- HS-CAN 500 kbit/s, PCM request 0x7E0, service 22 DID DD01: reported response 62 DD 01 03 7F 79 (229241 km), consistent with the observed cluster mileage of 142443 miles. Raspberry Pi transport validation pending.
- Alternative DD01 module addresses and MS-CAN cluster DID 61BB: investigate as fallback reads.
- F431 distance since DTC clear; F405 coolant, F45C oil temperature, F42F fuel level, F442 ECU voltage, F478 exhaust temperatures: validate standard PID decoding against FORScan.
- Future DPF soot loading, pressure, regeneration counters, engine hours, fuel consumption and read-only DTC history: research targets, not confirmed decoded signals.

Do not automatically replay catalogue requests. Keep passive capture as default; require explicit authorisation for bounded read-only diagnostic transmissions, verify network and adapter identity, and restore listen-only capture afterwards. Do not infer programming or write procedures from this catalogue.
