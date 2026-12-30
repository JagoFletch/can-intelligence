#!/usr/bin/env bash
# Stage a tested upgrade from the legacy switch-controlled network layout.
# Run only after explicit approval. Does not touch databases or credentials.
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat
umask 077
[[ $EUID -eq 0 ]] || { echo "Run with sudo"; exit 1; }
cd /opt/can-intelligence
[[ "$(git -c safe.directory="$PWD" symbolic-ref --short HEAD)" == feature/concurrent-networking || "$(git -c safe.directory="$PWD" symbolic-ref --short HEAD)" == feature/unified-capture-controller ]] || { echo "Unexpected branch"; exit 1; }
git -c safe.directory="$PWD" diff --quiet HEAD --
[[ -f /etc/hostapd/hostapd.conf && -x ./can-intelligence ]]
[[ ! -e /sys/class/net/wlan1 ]] || { echo "Remove experimental wlan1 first"; exit 1; }
[[ ! -e /etc/mileage-can-mode ]] || { echo "Existing CAN mode configuration; inspect before upgrading"; exit 1; }
export PATH="/usr/lib/go-1.24/bin:$PATH" GOTOOLCHAIN=local CGO_ENABLED=1
go test ./...
python3 -m unittest discover -s mileage_logger -v
python3 -m unittest discover -s deploy/tests -v
build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT
go build -trimpath -o "$build/can-intelligence" .
backup="$(mktemp -d /var/backups/mileage-network-upgrade.XXXXXXXX)"
# Preserve only executable and network/deployment configuration; no databases.
cp -a can-intelligence "$backup/can-intelligence"
cp -a /etc/systemd/system/mileage-*.service "$backup/"
cp -a /usr/local/sbin/mileage-* "$backup/"
cp -a /etc/mileage-dnsmasq.conf "$backup/"
git -c safe.directory="$PWD" rev-parse HEAD > "$backup/new-commit"
echo "Backup: $backup"
# Staging does not restart networking or stop the current SSH session.
install -m 0755 deploy/scripts/mileage-network-supervisor deploy/scripts/mileage-network-settings deploy/scripts/mileage-can-interface-setup /usr/local/sbin/
install -m 0644 deploy/systemd/mileage-network-select.service deploy/systemd/mileage-hostapd.service deploy/systemd/mileage-ap-dhcp.service deploy/systemd/mileage-can-interface-setup.service /etc/systemd/system/
install -m 0644 deploy/config/mileage-dnsmasq.conf /etc/mileage-dnsmasq.conf
# Explicitly disable the old publisher and verifier on the next boot.
systemctl disable mileage-mode-publish.service mileage-network-verify.service
systemctl enable NetworkManager.service wpa_supplicant.service mileage-network-select.service
systemctl disable NetworkManager-wait-online.service
install -m 0755 "$build/can-intelligence" ./can-intelligence.new
mv -f ./can-intelligence.new ./can-intelligence
systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/mileage-network-select.service /etc/systemd/system/mileage-hostapd.service /etc/systemd/system/mileage-ap-dhcp.service /etc/systemd/system/mileage-can-interface-setup.service
echo "Upgrade staged. Current processes have not been restarted."
echo "Keep the recovery backup path above and reboot manually only when ready."
echo "After reboot check both networking modes and http://192.168.50.1:8090/api/health"
