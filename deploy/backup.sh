#!/usr/bin/env bash
# Create a consistent, private snapshot of the two live databases.
# Run as root. No credentials or historic deployment backups are collected.
set -euo pipefail
umask 077
export LC_ALL=C
if [[ $EUID -ne 0 ]]; then echo "Run with sudo" >&2; exit 1; fi
if [[ $# -ne 1 ]]; then echo "Usage: sudo bash deploy/backup.sh /path/to/new-backup-directory" >&2; exit 1; fi
dest="$(realpath -m -- "$1")"
case "$dest" in
 /opt/can-intelligence|/opt/can-intelligence/*) echo "Keep private data outside the source repository" >&2; exit 1;;
esac
if [[ -e "$dest" ]]; then echo "Destination already exists; choose a new directory" >&2; exit 1; fi
main=/var/lib/can-intelligence/can-intelligence.db
mileage=/home/mileage/mileage-logger.db
for src in "$main" "$mileage"; do
 [[ -f "$src" ]] || { echo "Missing database: $src" >&2; exit 1; }
done
parent="$(dirname "$dest")"
mkdir -p -- "$parent"
mkdir -m 0700 -- "$dest"
# SQLite online backup handles WAL transactions and does not interrupt services.
python3 - "$main" "$mileage" "$dest" <<'PY'
import sqlite3, sys, pathlib, contextlib
main,mileage,dest=sys.argv[1:]
for source,filename in [(main,"can-intelligence.db"),(mileage,"mileage-logger.db")]:
    target=pathlib.Path(dest)/filename
    print("Backing up",source,flush=True)
    with contextlib.closing(sqlite3.connect(pathlib.Path(source).as_uri()+"?mode=ro",uri=True,timeout=30)) as src:
        with contextlib.closing(sqlite3.connect(target,timeout=30)) as out:
            src.backup(out,pages=4096,sleep=.1)
            print("Checking",filename,flush=True)
            result=out.execute("PRAGMA quick_check").fetchall()
            if result!=[("ok",)]: raise RuntimeError(f"Integrity check failed: {result}")
            if filename=="can-intelligence.db":
                print("CAN frames:",out.execute("SELECT COUNT(*) FROM can_frames").fetchone()[0],flush=True)
            else:
                print("Mileage sessions:",out.execute("SELECT COUNT(*) FROM shifts").fetchone()[0],flush=True)
PY
(
 cd "$dest"
 sha256sum can-intelligence.db mileage-logger.db > SHA256SUMS
 printf 'Created UTC: %s\n' "$(date -u +%FT%TZ)" > backup-info.txt
 git -C /opt/can-intelligence rev-parse HEAD >> backup-info.txt
 sha256sum -c SHA256SUMS
 du -sh .
)
# Mark successful completion only after all checks.
touch "$dest/COMPLETE"
echo "Private backup complete: $dest"
echo "Copy this directory to another physical device before replacing the SD card."
