#!/usr/bin/env bash
# Restore a backup made by deploy/backup.sh. Never overwrite an existing database.
set -euo pipefail
umask 077
if [[ $EUID -ne 0 || $# -ne 1 ]]; then echo "Usage: sudo bash deploy/restore.sh /path/to/backup" >&2; exit 1; fi
src="$(realpath -- "$1")"
[[ -f "$src/COMPLETE" && -f "$src/SHA256SUMS" ]] || { echo "Incomplete backup" >&2; exit 1; }
for unit in can-intelligence.service mileage-logger.service; do
 if systemctl is-active --quiet "$unit"; then echo "Stop $unit before restore" >&2; exit 1; fi
done
main=/var/lib/can-intelligence/can-intelligence.db
mileage=/home/mileage/mileage-logger.db
for target in "$main" "$mileage"; do
 for suffix in "" -wal -shm; do
  [[ ! -e "$target$suffix" ]] || { echo "Refusing to overwrite $target$suffix" >&2; exit 1; }
 done
done
id mileage >/dev/null
(
 cd "$src"
 sha256sum -c SHA256SUMS
)
for file in can-intelligence.db mileage-logger.db; do
 [[ "$(sqlite3 -readonly "$src/$file" 'PRAGMA quick_check;')" == ok ]] || { echo "Integrity check failed: $file" >&2; exit 1; }
done
install -d -m 0750 /var/lib/can-intelligence
install -o root -g root -m 0600 "$src/can-intelligence.db" "$main"
install -o mileage -g mileage -m 0600 "$src/mileage-logger.db" "$mileage"
echo "Both databases restored. Start the services only after hardware configuration is complete."
