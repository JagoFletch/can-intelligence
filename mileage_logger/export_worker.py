"""Background export worker for the OLED mileage logger."""

import json
import urllib.request
import urllib.error

from exporter import load_config, export_pending, pending_shifts


def run_export(db_path, events):
    try:
        if not pending_shifts(db_path):
            events.put(("export_result", "empty"))
            return
    except Exception:
        events.put(("export_result", "failed"))
        return

    try:
        config = load_config()
    except Exception:
        events.put(("export_result", "configuration_error"))
        return

    try:
        with urllib.request.urlopen(
            config["url"], timeout=5
        ) as response:
            health = json.load(response)

        if health.get("status") != "online":
            raise ValueError("Unexpected API response")

    except urllib.error.HTTPError:
        events.put(("export_result", "failed"))
        return

    except (urllib.error.URLError, OSError, TimeoutError):
        events.put(("export_result", "offline"))
        return

    except Exception:
        events.put(("export_result", "failed"))
        return

    events.put(("export_started", None))

    try:
        result = export_pending(db_path)

        if result["errors"]:
            status = "failed"
        elif result["exported"] == 0:
            status = "empty"
        else:
            status = "success"

    except Exception:
        status = "failed"

    events.put(("export_result", status))
