#!/usr/bin/env bash
# Stage a candidate binary, but do not activate it or start research.
set -euo pipefail
export LC_ALL=C PAGER=cat SYSTEMD_PAGER=cat GOTOOLCHAIN=local CGO_ENABLED=1
umask 077
die(){ echo "ERROR: $*" >&2; exit 1; }
[[ $EUID -ne 0 ]] || die "Run as your normal SSH user, not root."
[[ $(uname -m) == aarch64 ]] || die "64-bit ARM required."
[[ -x /opt/can-intelligence/can-intelligence ]] || die "Existing application binary not found."
cd "$(dirname "$(realpath "$0")")/.."
[[ $(git symbolic-ref --short HEAD) == feature/ai-bridge ]] || die "Expected the isolated research branch."
git diff --quiet HEAD -- || die "Tracked source changes must be committed first."
export PATH="/usr/lib/go-1.24/bin:$PATH"
command -v go >/dev/null || die "Go is unavailable."
command -v curl >/dev/null || die "curl is unavailable."
[[ $(go env GOARCH) == arm64 ]] || die "Expected native ARM64 build."
commit=$(git rev-parse HEAD)
stage="$HOME/can-research-trial-$commit"
[[ ! -e "$stage" ]] || die "Stage already exists; inspect it rather than overwrite it."
mkdir -m 0700 "$stage"
trap 'echo "Staging did not complete; existing running services have not been changed."' ERR
# Serialise build work on the Pi 3 and lower its scheduling priority.
nice -n 15 env GOMAXPROCS=2 go test -p 1 ./...
nice -n 15 env GOMAXPROCS=2 go build -p 1 -trimpath -o "$stage/can-intelligence" .
install -m 0600 deploy/systemd/can-research.service "$stage/can-research.service"
printf '%s\n' "$commit" > "$stage/commit"
sha256sum "$stage/can-intelligence" > "$stage/SHA256SUMS"
systemctl --no-pager is-active can-intelligence.service
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:8090/api/health > "$stage/pretrial-health.json"
echo "Staged: $stage"
echo "Existing core binary, services, network configuration and databases are unchanged."
echo "Do not activate until safely parked. Research remains disabled."
