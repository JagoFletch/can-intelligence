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
HOME Wi-Fi networks, VAN hotspot credentials and an optional
verified database backup.

It refuses to overwrite existing application installations
or databases.

Reboot manually with the physical switch in HOME mode.

## Operating modes

HOME:
- NetworkManager starts on demand.
- Provisioned HOME networks connect automatically.
- CAN simulation uses vcan0.

VAN:
- NetworkManager is not required for normal startup.
- Secure WPA2 hotspot and local DHCP are started.
- Web interface: http://192.168.50.1:8090
- DHCP does not advertise a default gateway.
- Phones can retain their mobile internet connection.
- Physical CAN interfaces remain listen-only by default.

Physical operating mode is recorded in /run/mileage-mode.
Verified networking is recorded in /run/mileage-network-mode.

Network fallback does not change the physical operating mode.

## CAN configuration

HS-CAN: can0, 500000 bit/s.
MS-CAN: can1, 125000 bit/s on the existing vehicle.

Adapter identity checks remain mandatory.
A fresh database requires MS-CAN configuration confirmation.

Live reception does not automatically store raw frames.
Historical captures and discovery sessions are preserved.

## Boot optimisations

- Parallel CAN and OLED application startup.
- Conditional NetworkManager startup.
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

## Recovery

Original boot configuration files are retained with the
.pre-mileage suffix.

Headless settings reduce local HDMI and keyboard recovery
options. Keep a separate working SD card available.

## Acceptance testing

Before replacing the working SD card, verify:

- HOME and VAN networking, including fallback.
- SSH and web interface in both modes.
- RTC time retention.
- OLED and all physical buttons.
- Both physical CAN networks.
- Live odometer and parking sensor functionality.
- Discovery session recording.
- Mileage logger persistence.
- Database backup and restoration.
- Boot performance.

Fresh installation and network fallback acceptance tests
remain outstanding.
