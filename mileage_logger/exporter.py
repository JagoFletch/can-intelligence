"""Export completed mileage sessions without altering original records."""

import hashlib
import json
import sqlite3

CONFIG_PATH = "/etc/mileage-export.json"

FIELDS = (
    "shift_date",
    "shift_start_time",
    "shift_end_time",
    "mileage_start",
    "cage_start_time",
    "leave_depot_time",
    "first_delivery_time",
    "last_delivery_time",
)


def load_config(path=CONFIG_PATH):
    with open(path) as f:
        config = json.load(f)

    url = config["url"]

    if not url.startswith("https://script.google.com/macros/s/"):
        raise ValueError("Invalid export URL")

    if not url.endswith("/exec"):
        raise ValueError("Invalid deployment URL")

    token = config["token"]

    if len(token) != 64 or any(
        c not in "0123456789abcdef" for c in token
    ):
        raise ValueError("Invalid export token")

    return config


def prepare_shift(ident, record):
    payload = {key: record[key] for key in FIELDS}
    payload["mileage_end"] = record["end_mileage"]

    if any(value is None or value == ""
           for value in payload.values()):
        raise ValueError("Incomplete shift record")

    canonical = json.dumps(
        [ident, payload],
        sort_keys=True,
        separators=(",", ":")
    )

    payload["export_id"] = hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()

    return payload


def pending_shifts(db_path):
    with sqlite3.connect(db_path) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS mileage_exports (
                shift_id INTEGER PRIMARY KEY,
                export_id TEXT NOT NULL UNIQUE,
                exported_at TEXT NOT NULL,
                sheet_row INTEGER
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS mileage_export_exclusions (
                shift_id INTEGER PRIMARY KEY,
                reason TEXT NOT NULL
            )
        """)

        rows = db.execute("""
            SELECT s.id, s.record
            FROM shifts s
            LEFT JOIN mileage_exports e
                ON s.id = e.shift_id
            WHERE s.state = 'complete'
                AND e.shift_id IS NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM mileage_export_exclusions x
                    WHERE x.shift_id = s.id
                )
            ORDER BY s.id
        """).fetchall()

    return [
        (ident, prepare_shift(ident, json.loads(record)))
        for ident, record in rows
    ]


def export_pending(db_path, config_path=CONFIG_PATH):
    import urllib.request
    from datetime import datetime, timezone

    config = load_config(config_path)
    pending = pending_shifts(db_path)

    exported = 0
    errors = []

    for offset in range(0, len(pending), 10):
        batch = pending[offset:offset + 10]

        body = json.dumps({
            "token": config["token"],
            "shifts": [payload for _, payload in batch]
        }).encode("utf-8")

        request = urllib.request.Request(
            config["url"],
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST"
        )

        with urllib.request.urlopen(request, timeout=30) as response:
            reply = json.load(response)

        if reply.get("status") not in ("success", "partial"):
            raise RuntimeError(
                reply.get("error", "Export rejected")
            )

        results = {}

        for result in reply.get("results", []):
            export_id = result.get("export_id")

            if export_id in results:
                raise RuntimeError("Duplicate response identifier")

            results[export_id] = result

        with sqlite3.connect(db_path) as db:
            for ident, payload in batch:
                export_id = payload["export_id"]
                result = results.get(export_id, {})

                if result.get("status") in (
                    "updated", "inserted", "duplicate"
                ):
                    db.execute("""
                        INSERT OR IGNORE INTO mileage_exports
                        (shift_id, export_id, exported_at, sheet_row)
                        VALUES (?, ?, ?, ?)
                    """, (
                        ident,
                        export_id,
                        datetime.now(timezone.utc).isoformat(),
                        result.get("row")
                    ))

                    exported += 1

                else:
                    errors.append({
                        "shift_id": ident,
                        "error": result.get(
                            "error", "Missing acknowledgement"
                        )
                    })

    return {
        "exported": exported,
        "errors": errors
    }
