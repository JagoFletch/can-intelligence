#!/usr/bin/env python3
"""Apply mileage computer boot settings, preserving partition identifiers."""

from pathlib import Path
import shutil
import re
import sys

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/")
template = Path(__file__).parent / "config/pi-hardware.conf"

def save(path, content):
    backup = path.with_name(path.name + ".pre-mileage")
    if not backup.exists():
        shutil.copy2(path, backup)
    path.write_text(content)

boot = root / "boot/firmware/config.txt"
cmdline = root / "boot/firmware/cmdline.txt"
fstab = root / "etc/fstab"

# Preserve vendor settings, but disable the unused graphics driver.
config = boot.read_text()
marker = "\n[all]\n# Mileage computer\n"
if marker in config:
    config = config.split(marker, 1)[0]
config = re.sub(
    r"(?m)^(\s*dtoverlay=vc4-kms-v3d[^\n]*)$",
    r"#\1",
    config
)

settings = [
    line for line in template.read_text().splitlines()
    if line.strip() and not line.startswith("#")
]

config += "\n[all]\n# Mileage computer\n"
config += "\n".join(settings) + "\n"

# Preserve the original root device and filesystem parameters.
args = cmdline.read_text().split()
args = [
    arg for arg in args
    if not arg.startswith(("console=", "loglevel="))
    and arg != "quiet"
]
args += ["quiet", "loglevel=3"]

# Preserve original devices, mount types and fsck settings.
rows = []
found = set()

for line in fstab.read_text().splitlines():
    fields = line.split()
    if len(fields) >= 6 and not line.lstrip().startswith("#"):
        mount = fields[1]
        if mount in ("/boot/firmware", "/"):
            option = (
                "x-systemd.automount"
                if mount == "/boot/firmware"
                else "noatime"
            )
            options = fields[3].split(",")
            if option not in options:
                options.append(option)
            fields[3] = ",".join(options)
            line = "\t".join(fields)
            found.add(mount)
    rows.append(line)

assert found == {"/", "/boot/firmware"}, "Unexpected fstab layout"

save(boot, config)
save(cmdline, " ".join(args) + "\n")
save(fstab, "\n".join(rows) + "\n")

print("Boot configuration updated")
