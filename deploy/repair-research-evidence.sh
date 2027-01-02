#!/bin/bash
set -euo pipefail
[[ $(id -u) == 0 ]] || { echo 'Run with sudo.' >&2; exit 1; }
id can-research >/dev/null
command -v setfacl >/dev/null || { echo 'ACL utility unavailable; install acl first.' >&2; exit 1; }
files=(
 /home/mileage/fuel-temp-drive.log
 /home/mileage/gear-position-test.log
 /home/mileage/gear-position-ignition-II.log
 /home/mileage/steering-angle-test.log
 /home/mileage/battery-shutdown.log
 /home/mileage/can-research/fuel-before.log
 /home/mileage/can-research/fuel-after.log
 /home/mileage/can-research/fuel-later.log
 /var/lib/can-intelligence/research/2026-12-31/battery-ignition-on.log
 /var/lib/can-intelligence/research/2026-12-31/battery-load1.log
 /var/lib/can-intelligence/research/2026-12-31/battery-load2.log
 /var/lib/can-intelligence/research/2026-12-31/battery-recovery.log
)
for f in "${files[@]}"; do
 if [[ ! -f "$f" || -L "$f" ]] || [[ $(realpath -e -- "$f") != "$f" ]]; then printf 'Missing or unsafe: %s\n' "$f"; continue; fi
 d=${f%/*}
 while [[ "$d" != / && -n "$d" ]]; do
  if ! runuser -u can-research -- test -x "$d"; then setfacl -m u:can-research:--x -- "$d"; fi
  d=${d%/*}
 done
 if ! runuser -u can-research -- test -r "$f"; then setfacl -m u:can-research:r-- -- "$f"; fi
 if runuser -u can-research -- test -r "$f" && ! runuser -u can-research -- test -w "$f"; then printf 'Read-only access: %s\n' "$f"; else printf 'Access check failed: %s\n' "$f"; fi
done
