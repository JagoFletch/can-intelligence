#!/usr/bin/env bash
# Activate a previously staged native binary. Run only while safely parked.
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat
umask 077
die(){ echo "ERROR: $*" >&2; exit 1; }
[[ $EUID == 0 && $# == 2 && $2 == --parked ]] || die "Usage: sudo bash $0 STAGE_DIRECTORY --parked"
stage=$(realpath "$1")
binary=/opt/can-intelligence/can-intelligence
backup=/var/lib/can-intelligence/trial-rollback
[[ -f "$stage/commit" && -f "$stage/SHA256SUMS" && -x "$stage/can-intelligence" ]] || die "Incomplete stage"
[[ -x "$binary" && ! -e "$backup" ]] || die "Existing binary missing or rollback already exists"
[[ $(uname -m) == aarch64 ]] || die "ARM64 required"
[[ $(systemctl is-active can-research.service || true) != active ]] || die "Stop research before activation"
[[ $(systemctl is-enabled can-research.service 2>/dev/null || true) != enabled ]] || die "Disable research before activation"
systemctl --no-pager is-active can-intelligence.service
mkdir -m 0700 "$backup"
# Copy the candidate into root-controlled storage before verifying it.
install -m 0700 "$stage/can-intelligence" "$backup/candidate"
hash=$(awk 'NR==1 {print $1}' "$stage/SHA256SUMS")
[[ $hash =~ ^[a-f0-9]{64}$ ]] || die "Invalid checksum"
printf '%s  %s\n' "$hash" "$backup/candidate" | sha256sum -c -
cp -p "$binary" "$backup/previous"
cp "$stage/commit" "$backup/commit"
# Do not install or start the research unit during this trial.
rollback(){
 trap - ERR
 echo "Activation failed. Restoring original binary." >&2
 systemctl stop can-intelligence.service || true
 install -m 0755 "$backup/previous" "$binary.rollback"
 mv -f "$binary.rollback" "$binary"
 systemctl start can-intelligence.service
}
trap rollback ERR
systemctl stop can-intelligence.service
install -m 0755 "$backup/candidate" "$binary.trial"
mv -f "$binary.trial" "$binary"
systemctl start can-intelligence.service
healthy=0
for attempt in $(seq 1 30); do
 if systemctl is-active --quiet can-intelligence.service && curl -fsS --max-time 1 http://127.0.0.1:8090/api/health > "$backup/posttrial-health.json" && curl -fsS --max-time 1 http://127.0.0.1:8090/api/signals/live > "$backup/posttrial-signals.json"; then
 healthy=1;break
 fi
 sleep 1
done
if [[ $healthy != 1 ]];then rollback;exit 1;fi
trap - ERR
echo "Trial core active. Research service has not been installed or started."
echo "Check GUI, receiver status, mileage logger and OLED before proceeding."
echo "Rollback binary: $backup/previous"
