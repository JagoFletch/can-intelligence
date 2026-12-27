#!/usr/bin/env bash
# Read-only deployment inventory. Does not export credentials, databases,
# SSH keys, NetworkManager connection contents or vehicle telemetry.
set -u
export LC_ALL=C SYSTEMD_PAGER=cat PAGER=cat
section(){ printf '\n=== %s ===\n' "$1"; }
section "Platform"
tr -d '\000' </proc/device-tree/model 2>/dev/null || true
printf '\n'
cat /etc/os-release
uname -m; uname -r
section "Repository"
cd /opt/can-intelligence || exit 1
git status --short --branch
git rev-parse HEAD
git ls-files
section "Untracked local files (names only)"
git ls-files --others --exclude-standard
section "Local build and backup files (names and sizes only)"
find . -maxdepth 1 -type f -printf '%f %s bytes\n' | sort
section "Toolchain"
go version; python3 --version; gcc --version | head -1
section "Installed packages"
dpkg-query -W -f='${Package}\t${Version}\n' 2>/dev/null | sort
section "Manually installed packages"
apt-mark showmanual
section "Local deployment files (names only)"
find /usr/local/bin /usr/local/sbin /etc/systemd/system /etc/udev/rules.d /etc/modules-load.d /etc/modprobe.d /etc/NetworkManager /etc/hostapd /etc/dnsmasq.d /etc/sysctl.d -maxdepth 3 \( -type f -o -type l \) -print 2>/dev/null | sort
section "Project units and dependencies (no environment contents)"
for unit in $(systemctl list-unit-files --no-legend 'mileage*' 'can-intelligence*' | awk '{print $1}'); do
  systemctl show "$unit" -p Id -p FragmentPath -p DropInPaths -p UnitFileState -p ActiveState -p After -p Before -p Requires -p Wants -p User -p Group
done
section "Enabled units"
systemctl list-unit-files --state=enabled --no-pager
section "Boot timing"
systemd-analyze time || true
systemd-analyze critical-chain --no-pager || true
systemd-analyze blame --no-pager | head -40
section "Boot configuration hardware directives"
for file in /boot/firmware/config.txt /boot/config.txt; do
 if [ -f "$file" ]; then
  printf '%s\n' "$file"
  grep -E '^([[:space:]]*(dtoverlay|dtparam|enable_uart|arm_64bit|disable_splash|boot_delay|gpu_mem|camera_auto_detect|display_auto_detect|include)[[:space:]]*=|\[)' "$file" || true
 fi
done
section "Hardware and kernel modules"
lsusb
lsmod
section "Persistent data paths and sizes (no contents)"
for file in /var/lib/can-intelligence /home/mileage/mileage-logger.db; do
 if [ -e "$file" ]; then du -sh "$file"; fi
done
section "Clock and groups"
timedatectl show -p Timezone -p LocalRTC -p NTPSynchronized
id mileage
section "Finished"
