#!/bin/bash
# Explicit, optional provisioning. Never restart or stop the core services.
set -euo pipefail
[[ $(id -u) == 0 ]] || { echo "Run as root." >&2; exit 1; }
db=/var/lib/can-intelligence/can-intelligence.db
dir=${db%/*}
unit=/etc/systemd/system/can-research.service
[[ -f "$db" && -f "$unit" ]] || { echo "Install the updated application and unit first." >&2; exit 1; }
command -v setfacl >/dev/null || { echo "Install the optional acl package first." >&2; exit 1; }
command -v sqlite3 >/dev/null || { echo "sqlite3 is required." >&2; exit 1; }
getent group can-research >/dev/null || groupadd --system can-research
id can-research >/dev/null 2>&1 || useradd --system --gid can-research --home-dir /var/lib/can-research --shell /usr/sbin/nologin can-research
install -d -o can-research -g can-research -m 0700 /var/lib/can-research
# Traverse only; do not grant directory listing or write access.
setfacl -m u:can-research:--x "$dir"
# Existing database files only. Never grant write access.
for f in "$db" "$db-wal" "$db-shm"; do
 if [[ -f "$f" ]]; then setfacl -m u:can-research:r-- "$f"; fi
done
# SQLite may recreate WAL/SHM. A named default ACL is constrained by the
# permissions requested by the file creator. Recheck after core restarts.
# This applies to future files in this dedicated database directory.
setfacl -m d:u:can-research:r-- "$dir"
# Fail closed if WAL/SHM permissions or the live database prevent a read.
# No writes, checkpoints, journal mode changes, or integrity scans.
runuser -u can-research -- timeout 3 sqlite3 -readonly -cmd '.timeout 500' "$db" 'PRAGMA query_only=ON; SELECT id FROM can_frames ORDER BY id DESC LIMIT 1;' >/dev/null || {
 echo "Read-only database probe failed. Research has not been enabled." >&2; exit 1;
}
for f in "$db" "$db-wal" "$db-shm"; do
 if [[ -e "$f" ]] && runuser -u can-research -- test -w "$f"; then
 echo "Unexpected write access to $f; research has not been enabled." >&2; exit 1
 fi
done
if runuser -u can-research -- test -w "$dir"; then
 echo "Unexpected write access to database directory." >&2; exit 1
fi
systemctl daemon-reload
echo "Read-only access verified. Research remains optional and has not been enabled or started."
echo "Rootless sandbox provisioning and isolation testing are separate prerequisites."
