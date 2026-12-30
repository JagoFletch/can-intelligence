# CAN Intelligence deployment

## Supported hardware

- Raspberry Pi 3 Model B Rev 1.2
- Raspberry Pi OS Lite 64-bit, Debian 13 Trixie
- DS3231 RTC on I2C bus 1, address 0x68
- SSD1306 OLED on I2C bus 1, address 0x3c
- Buttons BCM17, BCM27 and BCM22
- Physical mode selector BCM26, pull-up
- CANable V2 adapters using gs_usb

## Fresh installation

Use a separate SD card containing a fresh Raspberry Pi OS
installation with working internet access.

Clone the feature/unified-capture-controller branch of
JagoFletch/can-intelligence and run:

    sudo bash install.sh

The installer prompts for hostname, administrator account,
known Wi-Fi networks, hotspot credentials and an optional
verified database backup.

It refuses to overwrite existing application installations
or databases.

Reboot manually with the physical switch in automatic mode.

## Networking

GPIO26 high: automatic, with a continuously available local hotspot and periodic
upstream Wi-Fi discovery. GPIO26 low: forced hotspot-only mode. The switch is
monitored at runtime and does not change CAN mode.

NetworkManager owns wlan0. Hostapd and DHCP own the secondary wlan1 interface.
Both share the Pi's 2.4 GHz radio and must use the same operating channel.
Same-channel upstream connections can preserve hotspot associations. Cross-channel
connections require a brief hotspot restart because the tested firmware rejects CSA.
The hotspot retains its last channel when upstream connectivity is lost.

The web interface and SSH are available at 192.168.50.1 on MileagePi. DHCP does
not advertise a default gateway; no internet forwarding is provided.
The cog opens /settings. Network administration is restricted to direct requests
to 192.168.50.1:8090 from the hotspot DHCP range, with same-origin JSON checks.
Use only trusted hotspot clients: this local HTTP interface has no separate
administrator login or TLS. Do not forward port 8090 to the internet.
Open and WPA/WPA2 Personal profiles are supported. WPA3-only and enterprise
profiles are not editable through the form. Hidden SSIDs use directed scans;
their discovery on this firmware requires acceptance testing.

The supervisor publishes /run/mileage-network-status.json atomically.
The idle OLED displays independent Wi-Fi and hotspot readiness, SSIDs,
animated progress and errors. A button wakes it for five seconds.

## CAN configuration

Physical CAN is the default, independent of the network switch. For explicit
bench testing, write VIRTUAL to /etc/mileage-can-mode and restart the application
with the vehicle disconnected. PHYSICAL restores normal operation. A missing
file defaults to PHYSICAL; an invalid value fails closed.

HS-CAN: can0, 500000 bit/s.
MS-CAN: can1, 125000 bit/s on the existing vehicle.

Adapter identity checks remain mandatory.
A fresh database requires MS-CAN configuration confirmation.

Live reception does not automatically store raw frames.
Historical captures and discovery sessions are preserved.

## Boot optimisations

- Parallel CAN and OLED application startup.
- NetworkManager and hotspot supervisor independent of CAN startup.
- ZRAM swap.
- Early GPIO and RTC initialisation.
- Headless firmware settings.
- 400 kHz I2C.
- OLED framebuffer caching.
- Direct lgpio button handling.
- Deferred HTTP library imports.

The installer retains initramfs support for boot reliability.

## Measured performance

Existing optimised Pi:
- Original Linux startup: 37.374 seconds.
- Best VAN startup: 10.768 seconds.
- Best OLED readiness: 10.964 seconds.
- Best HS-CAN pipeline startup: 9.914 seconds.

These measurements exclude firmware startup.
Pipeline startup does not establish first valid CAN reception.
Fresh installation performance remains to be measured.

## Data protection

Use deploy/backup.sh to create consistent database backups.
Use deploy/restore.sh to restore verified backups.

Never overwrite an existing database during installation.
Never commit databases, Wi-Fi credentials or private keys.

## Maintenance

The installed Git checkout is retained in /opt/can-intelligence.
On fresh installations it is owned by root.

Review and test repository updates before deployment.
A Git update alone does not rebuild the executable or
install changed systemd services.

## Existing installation upgrade

After CI and bench tests pass, review the development branch and run
sudo bash deploy/upgrade-networking.sh from the installed checkout only with
explicit deployment approval. This builds and tests before staging changes,
backs up the executable and affected network service files, and does not reboot.
Record the printed backup path. Keep physical SD-card recovery available before
rebooting; a remote connection alone is not a guaranteed recovery path.

## Recovery

Original boot configuration files are retained with the
.pre-mileage suffix.

Headless settings reduce local HDMI and keyboard recovery
options. Keep a separate working SD card available.

## Acceptance testing

Before replacing the working SD card, verify:

- Automatic and forced hotspot-only networking, reconnection and cross-channel recovery.
- SSH and web interface in both modes.
- RTC time retention.
- OLED and all physical buttons.
- Both physical CAN networks.
- Live odometer and parking sensor functionality.
- Discovery session recording.
- Mileage logger persistence.
- Database backup and restoration.
- Boot performance.

Fresh installation, cross-channel recovery, web profile management and OLED
acceptance tests remain outstanding.
