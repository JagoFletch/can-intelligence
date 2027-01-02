# Assistant Working Notes

Keep these notes concise and aligned with the current project design. Do not resurrect retired workflows from the historical implementation notes.

## Current project direction

The application is a **manual CAN investigation tool**. Automatic interpretation and analysis have been retired.

The CAN navigation sections are:
1. Overview
2. Signal Activity
3. Discoveries

Parking and the general settings cog are additional controls.

Automatic CAN reception and interface preparation remain active; raw-frame storage is session-only. The receiver is independent of activity sessions and must not be started or stopped by the Signal Activity controls.

### Signal Activity modes

Each session selects exactly one analysis mode before it starts. The selected default is stored in `app_preferences` and remembered for later sessions; the mode is also stored on the session record. The receiver remains independent and is never started, stopped or reconfigured by session controls.

**Control-related discovery (`control`)** retains the baseline workflow:
1. Start a session and allow ordinary background traffic to settle.
2. Press **Exclude baseline** to snapshot observed message/bit values and stability.
3. Operate one vehicle control. New IDs and changes to previously stable bits are revealed; already fluctuating bits remain suppressed.
4. End the session and manually name messages, bytes or bits as discoveries.

**Live CAN activity grid (`grid`)** uses a separate session-local view:
- One squircle per standard/extended CAN ID; orange indicates recent received activity. Grid order is fixed by first observation for the session and never changes because of later traffic. New IDs append at the end; hidden IDs are removed and the remaining grid closes gaps automatically. Polling uses an incremental saved-frame cursor, not a full-session rescan.
- The grid can show CAN ID labels or a compact unlabelled layout. Compact preference is browser-local and independent of the remembered analysis mode.
- **Hide regularly repeating IDs** requires at least 8 frames over at least 3 seconds and interval coefficient of variation no more than 0.15. There is no maximum mean interval. Before applying a filter, the server processes all saved frames through an exact high-water mark so activity received since the last browser poll is included. This is a conservative timing filter, not a semantic classification.
- **Clear all seen so far** records a session-wide saved-frame boundary. Messages observed after that boundary can reappear. **Restore hidden IDs** reverses grid filters.
- Selecting an ID opens a targeted detail query for up to 1,000 recent frames, with byte/bit measurements. Once the session ends, message/byte/bit names can be manually saved to Discoveries.

All grid filters and baseline snapshots are session-local. They never delete or alter raw CAN frames or create persistent global exclusions. Sessions only define raw-frame ID boundaries; they do not start, stop or reconfigure the receiver.

Background-noise exclusions are persistent and keyed by network, CAN ID, standard/extended format, start bit, bit length and byte order. Only the selected active field is excluded. Never mark an entire CAN frame or message as noise when only selected fields are active. Removal restores one selected exclusion; bulk reset is not supported.

### Manual discoveries

Open a CAN message in Signal Activity to name and categorise the message. Individual changing bits and bytes can also be registered with their own name, category and notes.

Discoveries are entered by the user. Software may report factual measurements (samples, values, transitions, counts and frame boundaries), but must not infer meanings, functions, categories, confidence scores or automatic discoveries.

A message can contain multiple unrelated functions. Preserve message-level and field-level discoveries independently.

## Data and migration safety

- Preserve all raw CAN frames and capture history.
- Preserve historical analysis, training, interpretation and baseline tables/records. Do not drop or rewrite them as part of UI/source retirement.
- Keep every historical schema migration required to upgrade existing databases. Current application schema version is 26; migration v13 was moved into its own migration file when the old candidate-based hidden-signal implementation was retired.
- Do not delete data merely because its former UI or analysis code has been retired.
- Automatic factual CAN-message catalogue maintenance in `discovery.go` is not semantic interpretation and may remain. It is best-effort and runs in a separate transaction after raw-frame commits; catalogue errors must never roll back raw frames or stop the receiver.
- SocketCAN error frames must retain `is_error=1` and must not be catalogued as ordinary CAN messages.
- `scripts/export-dataset.sh` must use a consistent SQLite online-backup snapshot so it can run while the receiver is active. Include current manual activity/noise/discovery records and retained historical training, baseline and analysis records.
- Do not upload raw CAN data or access `JagoFletch/transit-can-data`; the user explicitly prohibited access.

## Repository and operating boundaries

- Work only in `JagoFletch/can-intelligence`.
- Canonical Pi development and signed OTA release branch: `feature/ai-bridge`. Other branches are experimental; integrate into this branch before deployment. Verify the signed `pi-development-channel` manifest revision matches the intended commit and CI is successful before calling a release ready. Never weaken provenance or ancestry checks.
- Inspect committed/pushed GitHub source rather than asking the user to paste source code.
- Do not start physical CAN capture or perform vehicle tests during code changes. Never transmit CAN unless the user has explicitly authorised the specific test. The user has explicitly authorised bounded, read-only UDS odometer reads, including IPC DID `0x6180`; do not broaden this authorisation to other diagnostic or control requests.
- Do not deploy to the Raspberry Pi without explicit user approval.
- All code changes must be committed and pushed before asking the user to deploy.
- Keep CI passing, including browser JavaScript syntax, Go tests and application build.

## Raspberry Pi

- Application directory: `/opt/can-intelligence`.
- Service: `can-intelligence`; HTTP port 8090; health endpoint `/api/health`.
- Database: `/var/lib/can-intelligence/can-intelligence.db`.
- Pi: Raspberry Pi 3, Debian 13/Trixie arm64, Go 1.24.4.
- Last verified installed binary: `7c299037497f06218b47a44c9e08da626af87afd` (1 January 2027). Binary revision is authoritative; source checkout may differ.
- Before deployment, verify branch, local commit, upstream commit and clean worktree. Back up the live executable only; do not back up the large SQLite database during routine updates. Verify the executable backup, deploy, restart and verify health/capture/session endpoints.
- Preserve receive-only HS-CAN and MS-CAN safeguards. Networking is now designed to be independent of CAN selection.

### SSH testing and CAN mode

- GPIO26 high selects automatic Wi-Fi plus hotspot; low selects forced hotspot only. Both allow physical CAN. Legacy API labels HOME/VAN refer only to virtual/physical CAN, not networking.
- Physical CAN is default; /etc/mileage-can-mode may explicitly select VIRTUAL for bench testing. Do not infer CAN mode from Wi-Fi connectivity.
- Hardware tests on 30 December confirmed concurrent wlan0 client and wlan1 hotspot, DHCP, web access, scanning across channels and explicit reconnection. Firmware rejects CSA; cross-channel restart remains an acceptance test.
- Network settings are restricted to the direct hotspot address; do not expose the local HTTP application publicly. Never log Wi-Fi credentials.
- For physical Transit CAN tests, keep both interfaces listen-only unless the user explicitly authorises a specific transmission.

## Confirmed Transit CAN adapter mapping and odometer testing

For the user's 2014 Ford Transit Mk8/V363, the confirmed physical assignments are:
- **HS-CAN:** OBD pins 6/14, 500,000 bit/s, logical interface `can0`, adapter serial `207C338C363050112`, USB path `1-1.3`.
- **MS-CAN:** OBD pins 3/11, 125,000 bit/s, logical interface `can1`, adapter serial `206C37A8484550102`, USB path `1-1.5`.

Keep pin pair, measured bitrate, adapter identity and logical interface distinct. These measured assignments supersede earlier test assumptions and any older notes that reverse the two bitrates. Both interfaces must be listen-only outside a specifically authorised diagnostic test.

The odometer discovery report's current explanatory notes state the correct mapping above. Historical JSON reports are immutable evidence of the test as it ran: an older report may still contain the previously reversed explanatory note and must not be rewritten to make it appear that the old test used the corrected documentation. The 21 December 2026 report returned by `/api/odometer/report` was generated at 16:49, before the dedicated HS-CAN IPC DID `0x6180` discovery was deployed; it therefore cannot contain an `hs_ipc_6180` result. The new test must be explicitly run in physical CAN mode with both correctly identified adapters connected before drawing conclusions from that DID.

## SSH session safety

- Never include `exit`, `logout`, `exec`, or another shell-terminating command in a block intended for the user's interactive SSH session.
- Avoid `set -e` and `set -euo pipefail` in interactive SSH paste-blocks. Use explicit conditional checks and STOP messages without closing the shell.
- Do not imply an SSH connection will remain open after a reboot, power-off or network restart.
- Use one-shot, clearly labelled command blocks and inspect before changing anything.

## User's command preferences

- Use British English.
- Use one action per section, with clear labels and concise explanations.
- Prefer inspect-before-change, executable-only backups for routine deployments, explicit verification and conservative commands.
- Avoid terminal commands that open an interactive pager or leave the user at a `(END)` prompt. Use non-pager options explicitly: `systemctl --no-pager`, `journalctl --no-pager`, and `git --no-pager`; for systemd commands that support it, set `SYSTEMD_PAGER=cat` as an additional safeguard. Do not use `less`, `more`, or pager-based defaults in user-facing command blocks.
- Never ask the user to test while driving.


## Ford OBD-II connector reference (generic reference; verify against this vehicle)

Source reviewed: FlexiHub, “OBD2 Pinout Explained”, Ford-specific table, last updated 1 October 2026:
https://www.flexihub.com/oobd2-pinout/

The page lists the following Ford connector assignments:
- Pins 6 (CAN High) and 14 (CAN Low): standard CAN, stated as 500 kbit/s.
- Pin 3 (Medium-Speed CAN High) and pin 11 (Medium-Speed CAN Low): stated as 125 or 250 kbit/s.
- Pin 1 (Infotainment CAN High) and pin 8 (Infotainment CAN Low): an additional CAN pair is listed, but the page gives no bitrate.
- Pins 2 and 10: Ford SCP / SAE J1850 PWM, 41.6 kbit/s.
- Pin 7: ISO 9141 / ISO 14230 K-Line.
- Pin 9: switched battery power.
- Pin 12: Flash EEPROM.
- Pin 13: FEPS ECU programming voltage.

Important interpretation for the 2014 Transit investigation:
- This is a generic Ford pinout summary, not a model-year-specific wiring diagram or proof of the exact Transit network topology. Do not treat its pin labels or nominal bitrates as definitive for this van.
- Simultaneous passive testing on 21 December 2026 established the measured rates on the labelled adapters: HS-CAN/can0 on OBD pins 6/14 receives valid traffic at 500 kbit/s; MS-CAN/can1 on pins 3/11 receives valid traffic at 125 kbit/s. The opposite rates produced no valid frames. This agrees with the generic Ford pinout summary above. Keep the physical pin pair, measured bitrate, adapter identity and logical network name as separate facts. Both interfaces must remain listen-only.
- The pin 1/8 infotainment CAN pair is a possible additional network worth investigating only after the two existing pairs are understood and safe physical access is established. The webpage does not establish its bitrate or whether it is present/accessible on this Transit.
- Do not transmit or apply test signals to unknown/vendor-option pins. Pins 12 and 13 are specifically identified as EEPROM/programming-related; do not probe them with CAN transmitters.
- The page's caution that manufacturer-option pins can carry other networks reinforces the need to distinguish connector pin assignment from network topology. Passive listening and verified wiring documentation should precede any active diagnostic experiment.

## Continuous signal catalogue

- Automatically collect passive physical CAN evidence independent of raw recording and research service. Live telemetry remains higher priority. Preserve existing raw SQLite history and aggregate catalogue data.
- Sampled history is bounded and starts prospectively; do not infer intermediate values from min/max or claim sampled distributions cover every raw frame. Distinguish observed evidence from validated signal identity.

## Semantic application versions

- VERSION is the single source of truth, strict MAJOR.MINOR.PATCH. Start at 0.5.0; 0.x.x is development (including 0.99.x), 1.0.0 is first stable release. Increment patch for fixes, minor for features, major for breaking stable releases. Every published release must advance the version. Keep Git revision and provenance for verification and troubleshooting; never use display version as a security identifier. The signed channel carries the version. Legacy OTA helpers must be upgraded separately to retain it.

- 0.5.1 OTA helper: lock contention is nonfatal; failed queued installs pause automatic retries; explicit Force update retries. Preserve research service enablement and running state. Existing hardware-disconnection, signed provenance, ancestry, integrity and rollback requirements remain. The helper itself requires one-time commissioning from the exact reviewed source commit; binary-only OTA does not replace it.

- 0.6.1 introduces separately attested fixed-name OTA helper assets. After commissioning the 0.6.1 worker once, future releases can replace the two helpers after core health/revision verification. Never accept arbitrary paths, URLs, or unsigned helper scripts. Keep the original verifier and systemd units outside the self-update path. Preserve the helper rollback pair and transaction recovery journal.

## Automotive interface direction (0.7.0)

- Prioritise glanceable vehicle telemetry over CAN research counters. Technical details and configuration are parked-use workflows. No claim of certified driving-mode lockout; implement verified motion gating separately.
- Consistent solid low-glare surfaces, large readable tabular numbers, clear labels, blue selection and amber warnings; do not rely on red/green distinctions alone. No decorative animation or blur; retain meaningful diagnostic activity and reduced-motion support. Responsive portrait/landscape layouts and native progress elements. Preserve API contracts and all discovery functions.
- References: Apple CarPlay HIG https://developer.apple.com/design/human-interface-guidelines/carplay and Android for Cars visual principles https://developers.google.com/cars/design/design-foundations/visual-principles. CSS pixels do not guarantee physical automotive touch-target dimensions; verify on target display.

- 0.7.1 restores the user's preferred atmospheric translucent glass surfaces and subtle gradients across both web pages. Preserve visual depth and lighter typography alongside ergonomic target sizes, legibility, responsive navigation and persistent OTA progress bars. Avoid replacing the visual language with opaque block-heavy cards. Prefer contextual controls and concise settings copy.

- 0.7.2 UI precision: keep navigation as a distinct floating glass dock with equal grid cells, no inactive button outlines, identical icon sizes and short labels. On portrait phones use 3×2 equal cells; preserve landscape layout. Use compact 18px checkbox marks within at least 44px labelled touch targets for discovery selection; avoid global input width/height leaking into checkbox styling. Preserve full confidence descriptions and CAN source information.

- 0.8.0: Reviewed diagnostic/passive evidence is seeded idempotently into research objectives and passed to the selected objective planner as unverified leads. Preserve evidence, rejected interpretations and existing user states. Do not promote based on plausible ranges alone. No raw logs or private location data included. Existing objective selection and resource protection remain in force.

- 0.8.1 adds a fixed-path historical evidence index, processing 512 KiB per protected research cycle. No raw duplication, no arbitrary file access, no new CAN transmission. Exposes file coverage in Research > Evidence and bounded change-count queries to the planner. Historical files may be inaccessible to the dedicated research user; report this explicitly, do not change permissions silently. This is an initial index, not automatic FORScan time correlation.

- 0.8.2 embeds the redacted 23 December diagnostic catalogue and extracts only allowlisted positive standard PID readings, with module request address, transaction, source digest, units and explicit unaligned status. Later reported BCMii SoC observations are separate, with no invented timestamps or raw response. Show references in Research > Evidence; provide only metadata to the external planner. No correlation or decoder promotion from snapshots alone.

- 0.8.3: version 2 local evidence index adds exact bit occupancy and byte/adjacent-pair sums, rebuilding summaries once and prioritising the four electrical-load stages. Compare baseline/headlights/headlights+blower/recovery with minimum coverage and reversible effect criteria; store bounded ranked associations, not validated signals. Display local stage means in Evidence; send only field identifiers and association scores to the external planner. No raw payload export, automatic actuation or decoder registration. Other experiment groupings remain future work.

- 0.8.4: user-initiated fuel verification (candidate rise, 250 ms sampling) preempts guarded automatic research via local core-health probe; cheap waiting and receipt confirmation do not block research indefinitely. Controlled research runs cancel the whole guarded cycle. Add explicit timestamped single-DID CSV reference import over existing loopback-only exchange route, independent of unaligned historical snapshots. Compare bounded candidate frames with unique nearest observations within 100 ms, no extrapolation or automatic registration. No raw timestamped samples sent to providers. Actual clocks and capture alignment require user verification. No arbitrary native FORScan import yet.

- 0.8.5 clarifies background investigation selection versus optional stationary hands-on tests, independent measurements and optional result review. Guided test start requires UI readiness confirmation. Persist bounded non-overlapping range assessments; repeated contradictions mark candidates disputed, never automatically validated or definitively rejected. Prevent recreation of already rejected exact definitions. Fuel priority guard retained.

- 0.8.6: Research workboard separates system/AI and user tasks with labelled icons, blue outlined pill controls versus amber rectangular user controls, translucent lanes, actual scoped operation and objective status, and persisted AI step rationale. Distinguish selected focus from available non-scheduled investigations; do not imply a multi-objective queue. User experiments, questions and independent measurements use dedicated treatments. This version is UI/workflow visibility, not automatic decoder promotion. Keep foreground fuel priority unchanged.

- 0.8.7: Every release must update RELEASE_NOTES.json with its exact VERSION and 1–6 concise user-facing changes, max 120 characters per line. Signed channel carries changes; worker validates and preserves them; Updates displays available notes or installed notes when current. Investigation opportunities default collapsed with title, subtitle, chevron and separate compact right-aligned Select/Resume button; expanded state survives status refresh. Retain distinctions between AI and human actions.

- 0.9.0: task-oriented information architecture. Dashboard = live gauges and parking aid; CAN monitor = raw activity; Signals = recognised/registered definitions; Calibration = fuel and parking procedures; Places = saved locations; Research = Investigations, Your tasks, Data & results, Activity log, AI settings, Diagnostics. Global function finder routes directly to existing DOM controls. Do not duplicate forms, bypass diagnostic authorisation or move live functions into research. Preserve floating glass navigation and user/AI visual distinction. Investigation row buttons only Select/Resume; state is shown in subtitle. This is a navigation revision, not a new research execution policy.

- 0.9.1 fixes the UI contract scanner falsely treating dynamic JavaScript selectors as static navigation markup; validates every actual nav button and every finder destination independently. Adds whitelisted settings fragment routing. Retains 0.9.0 changes because that release was not published.

- 0.9.2 reduces visible primary navigation to Vehicle, CAN tools and Research. Vehicle contains dashboard, calibration and places; CAN tools contains library, monitor and advanced diagnostic controls. Research contains Investigate, Your tasks and Results; AI settings and activity history become disclosures. Preserve existing functional IDs and handlers; no duplicate controls. Secondary destination buttons remain as hidden internal routing hooks. Function finder updated. No changes to safety interlocks.

- 0.9.3 simplifies page contents using compact disclosures and removes duplicate headings. OTA check always visible (temporarily disabled when busy); shared phase-specific progress bar, no build details, retains What's new and install safety confirmation. CAN transmission safety register renamed Permission to send messages to the van with plain-English listening/request distinction. All main-page functional IDs preserved. Existing backend behavior and safety unchanged.

- 0.9.4: remove red Your tasks workboard; global header bell routes to actual task forms, count pending observations, unfinished suggested tests (excluding active run), unregistered independent-measurement candidates and eligible registration approvals. Completed tests remain repeatable and are excluded from badge. Existing five-second status polling refreshes badge, unavailable state is labelled. No new AI scheduling policy; selected focus remains user-controlled. Automatic research switch lives inside one system activity card. Remove duplicate inbox question list and spurious advice.unlocks count (actually priority), group action instructions within cards, group results. No OTA design changes or CAN/safety changes.

- 0.9.5: enabled automatic research now selects runnable objectives without a user pin. User pin takes precedence when eligible; waiting/parked/completed/cooldown objectives are skipped, remaining ranked by base priority minus recent attempts. Persisted evidence milestones and step counts, not probability or estimated remaining work. Short status and count beside Investigations, no pause button. Clear pin in AI settings. Retain existing provider budget, cooldown, resource and foreground protections. Catalogue refresh at most daily even with a pin. No automatic decoder promotion.

- 0.9.6 adds explicit same-origin Research / Results full objective-step ledger export as JSON Lines. No row limit or result truncation; 64 MiB safety cap and bounded timeout fail whole export if exceeded. Separate read-only research database connection, temp files, one concurrent export, verify complete length, no raw capture database or automatic sharing. Trusted-LAN GUI access boundary unchanged. Review report before sharing. JSONL preserves multiline and structured content, avoids CSV spreadsheet formula interpretation. Provider tuning deliberately separate pending audit.

- 0.9.7 provider preflight, reliability ranking, two distinct recent 429s trigger 15-minute free-pool circuit. Provider failures excluded from objective cooldown/recent penalty. Reuse successful public search and pinned source records; shorten recent history. Retry restored evidence files. Manual allowlisted ACL repair script, no automatic root permission changes. Local hypothesis generation and independent multi-provider credentials remain separate follow-up work.

- 0.9.8: add free direct Groq and Google OpenAI-compatible fixed endpoints; extra provider config files mode 0600, loopback-only admin and disabled research edits, allowlisted model IDs, per-provider usage limits; existing primary config unchanged. Select available providers across cycles, no auto paid fallback. Direct free claims depend on user keeping billing disabled. Card UI mirrors requested dark glass design, local letter marks rather than network logos. New provider credentials required and actual model availability not verified with user accounts.

- 0.9.9 fixes missing unconfigured provider cards; always show Groq, Google AI Studio, OpenRouter and Add API key status. Preserves loopback-only SSH tunnel credential administration (ordinary LAN HTTP is plaintext). No keys embedded or shared. Existing provider credentials retained. Guided tests and advancement badges not part of this hotfix.

- 0.10.0 encrypted provider configuration AES-256-GCM with per-installation 0600 key, authenticated path binding; migration of existing saved JSON only, legacy environment files unchanged. Dedicated HTTPS port 8443, private local CA and short-lived leaf certificates for current local IP/host names, only research status and provider admin routes. Existing trusted-LAN access boundary remains (no new user authentication); certificate first trust requires trusted network and user installation. HTTP cannot accept remote key entry. TLS failure nonfatal; no external service. Encrypted store rollback to pre-0.10.0 cannot read new files. Guided tests and advancement badges still separate. Secure settings page supports free provider edits only; existing paid configuration requires original local admin. Connection test and live iPhone certificate installation not yet verified.

- 0.10.1: user explicitly accepts plaintext HTTP credential submission on trusted Wi-Fi. Remove HTTPS listener startup and certificate UI; retain encrypted AES-GCM storage and migration. Allow direct private same-subnet requests to actual Pi local host/interface on 8090, same-origin POST and existing custom header, reject forwarded requests. Existing loopback SSH remains optional. No additional authentication; peers on LAN can potentially intercept or change keys, so do not port-forward. Keep paid policy and pause research before edits. Legacy HTTPS code retained but not started. Guided discovery and advancement badges remain outstanding.

- 0.10.2 provider configuration dialog; fields editable during research; save under mutex after active research cancels/unwinds, bounded client retry of explicit research_draining response. Enabled flag preserved; active controlled experiments not cancelled. Manual model refresh and primary connection test still require research off. Trusted LAN and HTTP warning retained; paid budgets conditional. Browser verification outstanding. Guided discovery and advancement badges still outstanding.

- 0.10.3 automatic bounded local sampling: max six nonoverlapping attempted windows per source-linked candidate, one per guarded cycle, existing range assessment and audit rows; insufficient samples are not validation. New free defaults zero unlimited; existing saved limits deliberately preserved, change to 0 in GUI. Paid caps remain 1–100 with budgets. Actual provider/model recorded for new objective decisions (last attempt, not historical attribution), shared retrieved document lookup; no automatic registration. Evidence permissions still require repair on Pi; productive model ranking, guided discovery and advancement badges outstanding.

- 0.10.4 replaces fixed 30s scheduling with serialized work-driven dispatch, 200ms yield after actual work, 2–30s idle backoff and coalesced wake on control/credential changes. Resource guard and 30s healthy recovery retained. Local tests and evidence chunks prioritized; cloud gets a turn after four local tasks, no work if disabled. Deliberately NOT concurrent independent workers: shared SQLite writer, global cancellation/activity state and Pi memory budget need isolation first. Cloud requests may still block other research during a call. Live capture/fuel priority unchanged. External filesystem changes discovered via idle polling. Tests for wake/backoff added; physical performance not yet measured.

- 0.10.5 fixes the 0.10.4 compile failure (unused errors, log and os imports in research.go). No scheduler behaviour changed.

- 0.10.6 native Gemini endpoint/key header/candidate and usage parsing, Groq strict schema for objective decisions and test, low reasoning, approved free direct fallback, require_parameters on OpenRouter, seven-day productive action score blended with reliability. Per-provider test uses saved credentials and actual per-provider allowance; requires research disabled. Test note currently displays latest test across providers (not independent persisted status). Dynamic account model discovery and dynamic OpenRouter catalogue refresh still outstanding. No live credential verification. Existing caps and billing policy preserved.

- 0.10.7 shared team brief derived from persistent objective/evidence history (not a separate AI-generated multi-step plan). Mission, deterministic next milestone, recent tests, previous actions, exhausted source IDs (3 distinct empty terms per objective). Empty search/evidence results recorded no_evidence, exact duplicates blocked, legacy empty evidence excluded from scoring. Only indexed recordings queryable. API diagnostics per accounted call linked to objective/test/catalogue step, fixed error category, HTTP status when known, latency, retry interval, tokens. No raw API bodies/credentials exported. Old calls cannot be reconstructed. Dynamic catalogue discovery, guided tests, historical permissions and badges still outstanding. Build/OTA/live testing unverified.

- 0.10.8 AI health dashboard redesign: per-provider cards, human-readable statuses and retry hints, actual request/answer/evidence-action counts from research ledger, explicit configured allowance bars only when capped, no invented provider quota or cost. Technical model and accounting data retained collapsed. Responsive dark existing theme; text status independent of colour. No change to discovery scheduling or provider credentials. Counts are evidence actions, not validated discoveries. Build/OTA and actual device visual layout not yet verified.

- 0.10.9 current test Pi cannot run local LLM inference; user explicitly confirmed. Cloud providers remain sole AI inference path. Python script scheduler now accepts active queued/researching/testing objectives with candidate hypotheses, prioritising manually selected objective, retaining resource safeguards, source checks and execution caps. Python status is lightweight config/queue check (does not prove image can launch); safe per-script failure categories. Built-in candidate-test activity recorded separately with migration preserving history; no artificial work or local LLM chart. Other Go indexing/comparison not timed in new series yet. Actual sandbox availability and live execution not verified. No automatic raw script output sharing.

- 0.10.10 surfaces the existing manual BCMii battery refresh as a fixed task in Research / Your tasks / Perform a test. GET on existing battery refresh endpoint reports in-memory status only, never transmits. Explicit parked confirmation and original POST; existing gauge refresh stays. Counts pending until SoC response succeeds, does not count while running. Read result is provisional diagnostic evidence, not decoder validation. Completion is in-memory (returns pending after core restart). No background active CAN requests. No local LLM requirement. Build and vehicle test not yet verified.

- 0.10.11 Research gains AI tab, blue brain and icons on all four tabs. AI charts directly visible first, automatic research status/toggle, provider health/usage (open), provider settings, analysis limits, decision export/history and knowledge exchange moved to AI. Investigation priority remains on Investigate; task inbox and evidence/verified results remain in place. Top status indicator opens AI and task finder paths updated. Flat icon/label underline navigation shared with Vehicle and CAN workspace tabs, no boxed container, responsive and keyboard accessible. All original research DOM IDs checked for uniqueness, no backend changes. Build/device layout unverified.

- 0.10.12 fixes failed 0.10.11 UI contract: researchTaskCounts now takes explicit battery status argument; production passes latest status; isolated VM tests exercise missing/pending/running/completed states. Added battery GET fixture to browser harness. Local task count cases passed. Full CI/OTA pending. No change to diagnostic operation or layout.

- 0.10.13 mobile Settings redesign: flat icon tabs Updates/Connection/Wi-Fi, installed Version X and subdued available X, text/refresh check, collapsed release notes. Settings menu links to dedicated main-app preference views that mount original controls on entry and restore on leaving, preserving APIs and state. AI/notification/gauge/CAN exclusion/calibration groups; session recording mode still lives with recording tools via link because it is selected per session. Existing in-context shortcuts retained, not removed. Local LLM remains unsupported on test hardware. Build/device appearance unverified.

- 0.10.14 moves existing fuel calibration panel to Research / Your tasks / Perform a test; dashboard and calibration shortcuts navigate there. Task counter includes initial calibration or receipt pending, not passive monitoring or already calibrated idle. Existing backend and storage unchanged. 0.10.13 test and publish-pi jobs succeeded and signed channel manifest verified at 479f0ac; Pi retrieval issue not diagnosed locally. CI/OTA for 0.10.14 pending.
