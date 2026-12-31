#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat
[[ $EUID == 0 && $# == 1 && $1 == --parked ]] || { echo "Usage: sudo bash $0 --parked" >&2;exit 1; }
binary=/opt/can-intelligence/can-intelligence
backup=/var/lib/can-intelligence/trial-rollback
[[ -x "$backup/previous" ]] || { echo "Original binary not found" >&2;exit 1; }
if systemctl cat can-research.service >/dev/null 2>&1;then systemctl disable --now can-research.service;fi
systemctl stop can-intelligence.service
install -m 0755 "$backup/previous" "$binary.rollback"
mv -f "$binary.rollback" "$binary"
systemctl start can-intelligence.service
systemctl --no-pager status can-intelligence.service
echo "Original binary restored. Databases and backup retained; no database restore attempted."
