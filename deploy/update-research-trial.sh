#!/usr/bin/env bash
# Update a staged trial; retain original and immediate prior binaries.
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat
umask 077
die(){ echo "ERROR: $*" >&2; exit 1; }
[[ $EUID == 0 && $# == 2 && $2 == --parked ]] || die "Usage: sudo bash $0 STAGE_DIRECTORY --parked"
stage=$(realpath "$1")
binary=/opt/can-intelligence/can-intelligence
backup=/var/lib/can-intelligence/trial-rollback
[[ $(uname -m) == aarch64 && -x "$binary" && -x "$backup/previous" ]] || die "Existing trial and original rollback required"
[[ -f "$stage/commit" && -f "$stage/SHA256SUMS" && -x "$stage/can-intelligence" ]] || die "Incomplete stage"
[[ $(systemctl is-active can-research.service || true) == inactive ]] || die "Stop research before update"
[[ $(systemctl is-enabled can-research.service 2>/dev/null || true) == disabled ]] || die "Disable research before update"
for service in can-intelligence.service mileage-logger.service mileage-network-select.service; do
 systemctl is-active --quiet "$service" || die "Required service inactive: $service"
done
commit=$(cat "$stage/commit")
[[ $commit =~ ^[a-f0-9]{40}$ ]] || die "Invalid commit"
hash=$(awk 'NR==1 {print $1}' "$stage/SHA256SUMS")
[[ $hash =~ ^[a-f0-9]{64}$ ]] || die "Invalid checksum"
work=$(mktemp -d "$backup/update-$commit.XXXXXXXX")
install -m 0700 "$stage/can-intelligence" "$work/candidate"
printf '%s  %s\n' "$hash" "$work/candidate" | sha256sum -c -
cp -p "$binary" "$work/prior"
sha256sum "$backup/previous" > "$work/original-rollback.sha256"
echo OTA_STAGE:4
rollback(){
 trap - ERR
 echo "Update failed; restoring immediately preceding trial." >&2
 systemctl stop can-intelligence.service || true
 install -m 0755 "$work/prior" "$binary.rollback"
 mv -f "$binary.rollback" "$binary"
 systemctl start can-intelligence.service
}
trap rollback ERR
systemctl stop can-intelligence.service
install -m 0755 "$work/candidate" "$binary.trial"
mv -f "$binary.trial" "$binary"
echo OTA_STAGE:5
systemctl start can-intelligence.service
healthy=0
for attempt in $(seq 1 30); do
 if systemctl is-active --quiet can-intelligence.service && systemctl is-active --quiet mileage-logger.service && systemctl is-active --quiet mileage-network-select.service && curl -fsS --max-time 1 http://127.0.0.1:8090/api/health > "$work/health.json" && curl -fsS --max-time 1 http://127.0.0.1:8090/api/signals/live > "$work/signals.json" && curl -fsS --max-time 1 http://127.0.0.1:8090/api/transmission/safety > "$work/safety.json"; then
 healthy=1;break
 fi
 sleep 1
done
if [[ $healthy != 1 ]]; then echo "ERROR: Updated core failed health checks" >&2;rollback;exit 1;fi
sha256sum -c "$work/original-rollback.sha256"
trap - ERR
echo OTA_STAGE:6
echo "Updated trial core active: $commit"
echo "Immediate prior binary: $work/prior"
echo "Original rollback retained: $backup/previous"
echo "Research remains stopped. Check GUI, OLED and mileage logger before starting it."
