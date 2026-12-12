# Assistant Working Notes

Keep these notes concise and aligned with the current project design. Do not resurrect retired workflows from the historical implementation notes.

## Current project direction

The application is a **manual CAN investigation tool**. Automatic interpretation and analysis have been retired.

The only navigation sections are:
1. Overview
2. Signal Activity
3. Discoveries

Automatic CAN reception, interface preparation and raw-frame storage remain active. The receiver is independent of activity sessions and must not be started or stopped by the Signal Activity controls.

### Signal Activity workflow

1. Start a manually defined activity session; live CAN messages appear immediately.
2. Leave the vehicle untouched long enough to establish its ordinary background traffic.
3. Press **Exclude baseline**. The application snapshots each message and bit observed so far, including whether each bit remained stable. Baseline traffic is hidden from the workspace, but raw frames remain stored.
4. Operate one switch, pedal or control. Existing messages appear only when a bit that was stable in the baseline changes; messages not seen in the baseline appear when first received. Bits that were already fluctuating in the baseline are ignored as background.
5. End the session when the investigation is complete. Individual fields can then be manually registered as discoveries or persistent background noise.

The baseline is session-local and does not create persistent background-noise exclusions. Existing manually registered exclusions remain persistent across sessions. Re-taking the baseline replaces the previous snapshot using all frames observed so far in that session.

Sessions only define raw-frame ID boundaries; they do not start, stop or reconfigure the receiver.

Background-noise exclusions are persistent and keyed by network, CAN ID, standard/extended format, start bit, bit length and byte order. Only the selected active field is excluded. Never mark an entire CAN frame or message as noise when only selected fields are active. Removal restores one selected exclusion; bulk reset is not supported.

### Manual discoveries

Open a CAN message in Signal Activity to name and categorise the message. Individual changing bits and bytes can also be registered with their own name, category and notes.

Discoveries are entered by the user. Software may report factual measurements (samples, values, transitions, counts and frame boundaries), but must not infer meanings, functions, categories, confidence scores or automatic discoveries.

A message can contain multiple unrelated functions. Preserve message-level and field-level discoveries independently.

## Data and migration safety

- Preserve all raw CAN frames and capture history.
- Preserve historical analysis, training, interpretation and baseline tables/records. Do not drop or rewrite them as part of UI/source retirement.
- Keep every historical schema migration required to upgrade existing databases. Current application schema version is 20; migration v13 was moved into its own migration file when the old candidate-based hidden-signal implementation was retired.
- Do not delete data merely because its former UI or analysis code has been retired.
- Automatic factual CAN-message catalogue maintenance in `discovery.go` is not semantic interpretation and may remain. It is best-effort and runs in a separate transaction after raw-frame commits; catalogue errors must never roll back raw frames or stop the receiver.
- SocketCAN error frames must retain `is_error=1` and must not be catalogued as ordinary CAN messages.
- `scripts/export-dataset.sh` must use a consistent SQLite online-backup snapshot so it can run while the receiver is active. Include current manual activity/noise/discovery records and retained historical training, baseline and analysis records.
- Do not upload raw CAN data or access `JagoFletch/transit-can-data`; the user explicitly prohibited access.

## Repository and operating boundaries

- Work only in `JagoFletch/can-intelligence`.
- Current working branch: `feature/unified-capture-controller`.
- Inspect committed/pushed GitHub source rather than asking the user to paste source code.
- Do not start physical CAN capture or perform vehicle tests during code changes. Never transmit CAN.
- Do not deploy to the Raspberry Pi without explicit user approval.
- All code changes must be committed and pushed before asking the user to deploy.
- Keep CI passing, including browser JavaScript syntax, Go tests and application build.

## Raspberry Pi

- Application directory: `/opt/can-intelligence`.
- Service: `can-intelligence`; HTTP port 8090; health endpoint `/api/health`.
- Database: `/var/lib/can-intelligence/can-intelligence.db`.
- Pi: Raspberry Pi 3, Debian 13/Trixie arm64, Go 1.24.4.
- The Pi has **not** received the current manual-workflow redesign. Do not assume its checkout or schema is current.
- Before deployment, verify branch, local commit, upstream commit and clean worktree. Back up both the live executable and SQLite database, verify checksums, deploy, restart and verify health/capture/session endpoints.
- Preserve the existing automatic HOME/VAN network selection and receive-only HS-CAN setup.

## SSH session safety

- Never include `exit`, `logout`, `exec`, or another shell-terminating command in a block intended for the user's interactive SSH session.
- Avoid `set -e` and `set -euo pipefail` in interactive SSH paste-blocks. Use explicit conditional checks and STOP messages without closing the shell.
- Do not imply an SSH connection will remain open after a reboot, power-off or network restart.
- Use one-shot, clearly labelled command blocks and inspect before changing anything.

## User's command preferences

- Use British English.
- Use one action per section, with clear labels and concise explanations.
- Prefer inspect-before-change, backups, explicit verification and conservative commands.
- Never ask the user to test while driving.
