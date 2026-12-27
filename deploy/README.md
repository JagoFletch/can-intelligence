# Deployment baseline (27 December 2026)

These scripts and systemd units were transcribed from the working Raspberry Pi 3 Model B Rev 1.2 installation. They are a reference baseline, not a finished installer. Do not deploy them blindly onto a fresh machine.

## Confirmed platform
- ARM64 Raspberry Pi OS / Debian 13 Trixie, Raspberry Pi kernel 6.18.50+rpt-rpi-v8
- Go 1.24.4, Python 3.13.5, gpiod 2.2.1, NetworkManager 1.52.1
- DS3231 RTC: I2C bus 1, 0x68; SSD1306: bus 1, 0x3c
- Buttons BCM17, BCM27, BCM22; mode selector BCM26 pull-up (1 HOME, 0 VAN)
- Boot configuration: dtparam=i2c_arm=on and dtoverlay=i2c-rtc,ds3231
- CAN adapter identity must be verified by USB serial, path and gs_usb driver; existing mappings in adapter_identity.go. HS 500000; MS 125000 confirmed on the existing vehicle and persisted in its database.
- HOME uses vcan0; VAN uses can0 and can1 only when verified, listen-only by default.
- VAN hotspot address 192.168.50.1/24; hostapd and dnsmasq, exclusive wlan0 ownership.
- SSH in both modes, local timezone Europe/London.

## Provisioning requirements
Install packages from packages.txt and build/test the application before prompting for deployment credentials. Use local terminal prompts with hidden password input, not arguments printed into command history. Permit one or more HOME SSIDs, a secure WPA2 hotspot password, hostname, administrator account and optional SSH public key. Use locally generated root-restricted configuration, never commit credentials, private keys or raw vehicle databases. A fresh host requires initial internet access (e.g. Ethernet or an existing Wi-Fi connection) to clone and install packages.

The preserved scripts currently expect two specifically named NetworkManager profiles (Mileage-HOME and Chilly). Generalise profile selection before using them on new installations. Keep the service account separate from the configurable administrator account, and preserve database permissions and existing service behaviour.

## Data
Existing data: /var/lib/can-intelligence (approximately 7.6 GB at audit), /home/mileage/mileage-logger.db. Use consistent SQLite backups, not copies of active database files without their WAL. Restore on a separate test card; do not overwrite the working SD card.

## Boot baseline and candidate optimisations
systemd-analyze reported kernel 5.620 s and userspace 31.754 s (37.374 s total); multi-user.target at 31.016 s userspace. This does not measure firmware startup or functional readiness.
Network selection 7.411 s, NetworkManager 6.625 s, wait-online 6.593 s, cloud-init-main 5.044 s, cloud-init-local 2.128 s; times overlap. The current mode marker depends on verified network connectivity. Decouple network configuration from physical mode selection only after defining safe failure/fallback semantics; never weaken adapter identity or physical CAN mode protections. Remove unnecessary cloud-init waits only after provisioning. Benchmark each change. Keep RTC, SSH, filesystem integrity, and persistent data.

## Still required
- Sanitised live hostapd and DHCP settings, including any relevant systemd override.
- Verified stable CAN interface naming for the replacement installation; handle identity mismatches by failing closed.
- Interactive installer and credential provisioning, backup/restore, and validation on a separate SD card.
- Hardware acceptance test (HOME and VAN, SSH, RTC, OLED, all buttons, live odometer, parking, discovery session recording, mileage persistence).
