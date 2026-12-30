#!/usr/bin/env bash
# Fresh installation only. Run on Raspberry Pi OS Lite 64-bit (Trixie).
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat
umask 022
die(){ echo "ERROR: $*" >&2; exit 1; }
[[ $EUID -eq 0 ]] || die "Run sudo bash install.sh"
[[ -t 0 && -t 1 ]] || die "Use an interactive terminal"
cd "$(dirname "$(realpath "$0")")"
source_dir="$PWD"
branch=$(git -c safe.directory="$source_dir" symbolic-ref --short HEAD)
origin=$(git -c safe.directory="$source_dir" remote get-url origin)
git -c safe.directory="$source_dir" diff --quiet HEAD -- ||
 die "Commit tracked source changes before installing"
[[ "$(uname -m)" == aarch64 ]] || die "64-bit ARM required"
. /etc/os-release
[[ "${VERSION_CODENAME:-}" == trixie ]] || die "Debian 13 Trixie required"
[[ -f /boot/firmware/config.txt ]] || die "Raspberry Pi firmware configuration missing"
grep -aq 'Raspberry Pi 3 Model B Rev 1.2' /proc/device-tree/model || die "Installer currently validated for Raspberry Pi 3 Model B Rev 1.2 only"
for path in /opt/can-intelligence /var/lib/can-intelligence /home/mileage/mileage-logger.db /etc/systemd/system/can-intelligence.service /etc/systemd/system/mileage-logger.service; do
 [[ ! -e "$path" ]] || die "Existing installation or data found at $path; installer will not overwrite it"
done
# Build before making network changes. A fresh OS needs initial internet access.
mapfile -t packages < <(grep -Ev '^[[:space:]]*(#|$)' deploy/packages.txt)
apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "${packages[@]}"
export PATH="/usr/lib/go-1.24/bin:$PATH" GOTOOLCHAIN=local CGO_ENABLED=1
go version
go mod download
go test ./...
python3 -m unittest discover -s mileage_logger -v
python3 -m unittest discover -s deploy/tests -v
build="$(mktemp -d)"
trap 'rm -rf -- "$build"' EXIT
go build -trimpath -o "$build/can-intelligence" .
# Keep the fixed service account separate from the interactive administrator.
getent group i2c >/dev/null || groupadd --system i2c
getent group gpio >/dev/null || groupadd --system gpio
if ! id mileage >/dev/null 2>&1; then
 adduser --disabled-password --gecos "" mileage
fi
usermod -aG i2c,gpio mileage
python3 deploy/provision.py
read -r -p "Optional verified backup directory (blank for empty databases): " backup
install -d -m 0755 /opt/can-intelligence
# Preserve Git history and future update capability.
git -c safe.directory="$source_dir" clone --no-hardlinks \
 --single-branch --branch "$branch" "$source_dir" /opt/can-intelligence
git -C /opt/can-intelligence remote set-url origin "$origin"
install -m 0755 "$build/can-intelligence" /opt/can-intelligence/can-intelligence
install -d -m 0750 /var/lib/can-intelligence
install -m 0755 deploy/scripts/mileage-* /usr/local/sbin/
install -m 0644 deploy/systemd/*.service /etc/systemd/system/
for dir in deploy/systemd/*.service.d; do
 install -d -m 0755 "/etc/systemd/system/${dir##*/}"
 install -m 0644 "$dir"/*.conf "/etc/systemd/system/${dir##*/}/"
done
install -m 0644 deploy/config/mileage-dnsmasq.conf /etc/mileage-dnsmasq.conf
install -m 0644 deploy/config/modules.conf /etc/modules-load.d/mileage.conf
# Apply vehicle computer hardware settings.
install -d /etc/rpi/swap.conf.d
install -m 0644 deploy/config/99-mileage-zram.conf /etc/rpi/swap.conf.d/
install -m 0644 deploy/config/mileage-hardware.conf /etc/modules-load.d/
install -m 0644 deploy/config/mileage-headless.conf /etc/modprobe.d/
install -m 0644 deploy/config/99-mileage-hardware.rules /etc/udev/rules.d/
python3 deploy/configure-boot.py

if [[ -d /etc/cloud ]]; then
 touch /etc/cloud/cloud-init.disabled
fi

timedatectl set-timezone Europe/London
if [[ -n "$backup" ]]; then
 bash deploy/restore.sh "$backup"
fi
# Prevent the distribution hostapd unit competing with the project unit.
systemctl disable --now hostapd.service 2>/dev/null || true
systemctl mask hostapd.service
systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/mileage-*.service /etc/systemd/system/can-intelligence.service
# The network supervisor manages the client and hotspot independently.
systemctl disable NetworkManager-wait-online.service
systemctl enable NetworkManager.service wpa_supplicant.service
systemctl disable bluetooth.service sshswitch.service rpi-eeprom-update.service 2>/dev/null || true
systemctl mask keyboard-setup.service systemd-binfmt.service
systemctl enable ssh.service avahi-daemon.service
systemctl enable mileage-network-select.service mileage-can-interface-setup.service can-intelligence.service mileage-logger.service
# Do not switch the network underneath the interactive installer.
echo "Installation staged successfully. Reboot with the physical switch in automatic mode."
echo "Use the administrator account you configured. Web interface: http://$(hostname):8090"
echo "Hotspot web interface: http://192.168.50.1:8090"
echo "Existing adapter identity checks are retained; fresh MS-CAN needs confirmation."
echo "Reboot manually with sudo reboot when ready."
