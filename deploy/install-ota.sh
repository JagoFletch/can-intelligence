#!/usr/bin/env bash
set -euo pipefail
[[ $EUID == 0 ]] || { echo "Run with sudo"; exit 1; }
cd "$(dirname "$(realpath "$0")")/.."
[[ $(uname -m) == aarch64 && -x /opt/can-intelligence/can-intelligence ]] || exit 1
install -d -m 0755 /usr/local/libexec
install -d -m 0700 /var/lib/can-ota
install -o root -g root -m 0755 deploy/scripts/can-ota /usr/local/libexec/can-ota
install -o root -g root -m 0755 deploy/update-research-trial.sh /usr/local/libexec/can-ota-activate
install -o root -g root -m 0644 deploy/systemd/can-ota@.service /etc/systemd/system/can-ota@.service
install -o root -g root -m 0644 deploy/systemd/can-ota.timer /etc/systemd/system/can-ota.timer
# Build a small read-only executable metadata inspector without running as root.
[[ -n ${SUDO_USER:-} && $SUDO_USER != root ]] || { echo "Use sudo from the normal SSH account"; exit 1; }
temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT
chmod 0755 "$temp"
chown "$SUDO_USER" "$temp"
sudo -u "$SUDO_USER" env PATH="/usr/lib/go-1.24/bin:$PATH" GOTOOLCHAIN=local go build -o "$temp/ota-version" ./cmd/ota-version
install -o root -g root -m 0755 "$temp/ota-version" /usr/local/libexec/can-ota-version
/usr/local/libexec/can-ota-version /opt/can-intelligence/can-intelligence
systemctl daemon-reload
# Enable the timer only after the verifier and the new core are commissioned.
echo "OTA helper installed; no services restarted."
