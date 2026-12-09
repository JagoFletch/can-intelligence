# Assistant Working Notes

This file records operational rules and project-specific reminders for future assistant sessions. Keep it concise, factual, and updated when a new recurring issue or user instruction is established.

## SSH session safety

- **Never include `exit`, `logout`, or another shell-terminating command in a command block intended to be pasted into the user's interactive SSH session.**
- In particular, do not use `exit 1` for a failed preflight check. It terminates the remote login shell and closes the SSH connection. This happened during the 2026-12-03 deployment preflight: the Pi was on commit `fca1d307e60d989de0af83e02327122b429fbfba`, not the expected `708cf32372447bfdde4c726b7fdba6e2dace3b8e`; the explicit `exit 1` caused the session to close.
- Avoid `set -e` (and `set -euo pipefail`) in interactive SSH paste-blocks: an unexpected non-zero command can terminate the shell/session. Prefer explicit `if ...; then ...; else ...; fi` checks, print a clear STOP message, and skip subsequent operations without exiting the shell.
- Do not use `exec`, `logout`, or shell replacement/termination tricks in interactive SSH instructions.
- Make preflight and deployment blocks safe to paste into the existing SSH session. On a failed check, report the failure and leave the prompt/session open.
- If a multi-step operation must stop after a failed check, structure it inside an `if`/conditional block rather than terminating the user's shell.
- Never imply that an SSH connection will remain open after a command that intentionally reboots, powers off, or restarts networking; avoid such operations unless explicitly required and agreed.

## Repository and project boundaries

- Work only in `JagoFletch/can-intelligence` for this project.
- Never inspect, fetch, push to, or otherwise access `JagoFletch/transit-can-data`; the user explicitly prohibited access.
- Do not upload raw CAN data.
- All code changes must be committed and pushed before asking the user to deploy.
- Inspect committed/pushed GitHub source rather than asking the user to paste source code.
- Do not start physical CAN capture or Guided Training unless the user explicitly authorises it.
- Never transmit CAN; the application is receive-only.

## Pi operating procedure

- Pi application directory: `/opt/can-intelligence`.
- Service: `can-intelligence`; HTTP port 8090; health endpoint `/api/health`.
- Database: `/var/lib/can-intelligence/can-intelligence.db`.
- For all deployment instructions, verify the branch, local commit, upstream commit, and clean worktree without terminating the SSH shell.
- Do not assume the Pi checkout is already at the latest pushed commit. It may be behind GitHub; report the exact mismatch and provide a safe fast-forward update procedure.
- Back up the currently installed executable before replacing it. Verify the installed executable's embedded Git revision after deployment.
- A service restart may briefly interrupt the web UI. Do not combine deployment with starting capture or Guided Training.

## User's command preferences

- Use one-shot, clearly labelled command blocks and inspect before changing anything.
- Keep commands conservative and explain what they will do.
- Never ask the user to test while driving. Training tests must be stationary with the handbrake firmly applied and engine off unless the specific exercise explicitly requires ignition II.


## Guided Training redesign (2026-12-03)

- Keep each action prompt to one physical control action. Action countdowns are 5 seconds; observation windows remain 8 seconds.
- Keep the active training screen concise: one current instruction, a clear action/recording label, and the countdown. Avoid paragraphs during an exercise.
- Ignition protocol records position 0 baseline, position I settled, position II settled, the II-to-I transition/residual window, settled position I, and a final return to position 0.
- Baseline recordings retain all background CAN traffic. They are reference conditions, not noise filters; analysis must distinguish background, state-specific and transition/residual activity later.
- Provide a dedicated clutch released/depressed/released exercise. Gear-selection exercises must remain unavailable in the UI and rejected by the backend until the clutch pedal's CAN state has been independently identified and verified by the analysis system. Completing the clutch exercise alone is not proof of identification; do not infer or manually bypass this prerequisite.
- Do not start capture or training during code changes or deployment. User must explicitly authorise any vehicle test.


## Mandatory vehicle baseline

- A dedicated `vehicle_baseline` guided test must be completed and saved before any other guided test can start. Enforce this in both the HTTP handler and `createTrainingSession`; UI disabling alone is not sufficient.
- The baseline records ignition position 0, position I settled, position II settled, the II-to-I transition/residual period, settled position I, and returned position 0. Keep the engine OFF and retain every raw frame.
- Observation timers: 60 seconds at initial position 0, 60 seconds at position I, 90 seconds at position II, 30 seconds for II-to-I transition/residual, 60 seconds at settled position I, and 60 seconds at returned position 0. Key movements have a 5-second action countdown.
- Only a non-empty, successfully completed baseline is persisted in `vehicle_baselines`; save its metadata atomically with completion. Aborted, interrupted, failed, or empty captures must not unlock other tests. Historical ignition exercises do not count as this mandatory baseline.

## Baseline-aware comparison

- `GET /api/analysis/baseline` builds an on-demand comparison report for every stored guided-training session, including historical sessions. The Guided Training page exposes this through **Compare all recorded tests**.
- The first comparison layer is message-level: it compares CAN ID, standard/extended format and DLC; reports reference/test frame rates and payload counts; and counts exact payloads shared with or new relative to the matched baseline state.
- Baseline position 0 combines the initial and returned settled phases; position I combines both settled phases; position II uses its settled phase; the II-to-I residual phase remains a separate transition reference.
- A comparison is only made when the training session's network ID, interface and bitrate exactly match the saved baseline and the protocol/phase has a defensible ignition-state mapping. Unknown or ambiguous states (including clutch and central-locking phases, and the gear neutral baseline) are explicitly left unmatched.
- A message seen in the baseline is contextual background evidence, not noise. No messages, payloads, candidates or raw frames are removed or suppressed. New payloads are differences only; they do not prove a control signal.
- This is the first message-level comparison stage. Existing signal-candidate confidence and candidate calculations are not yet recalculated using baseline byte/bit distributions. That should be a later, separately tested stage; do not claim baseline-adjusted signal confidence until implemented.
- The comparison is computed from saved phase boundaries and retained frames; it does not start a capture, change CAN configuration, or transmit CAN.


## Monotonic guided-training timers

- Live phase durations are measured with Go's process-local monotonic clock; UTC wall-clock timestamps remain in SQLite for audit and CAN-frame correlation.
- The browser countdown is informational. Server-side advance and completion checks use the monotonic timer.
- A process restart invalidates any in-memory phase timer. Running sessions are interrupted during startup recovery and must not resume from persisted wall-clock timestamps.
- Do not attempt to reconstruct a monotonic timer from UTC timestamps after a restart.


## Validated interrupted baseline recovery

- A narrowly scoped recovery operation may promote an interrupted `vehicle_baseline` session only when all ten expected phases and their retained CAN frame ranges independently satisfy the protocol durations.
- Validate the entire capture's frame timestamps in ID order, capture/frame counts, no CAN error or remote frames, phase boundaries, receive-only `can0` metadata, matching session/capture bitrate, and the expected application-restart interruption markers.
- The capture's network record bitrate is descriptive/default metadata; the actual capture record and training-session bitrate are authoritative for the bitrate used.
- Wall-clock `ended_at` metadata may be corrected to the final validated frame timestamp. Record recovery in the capture description and training-session error/audit text. Never edit or delete raw CAN frames.
- Recovery must be an explicit POST for a specific session, reject active capture/training, run in one SQLite transaction, and never run automatically at startup.


## Baseline-informed signal context (in development)

- Schema version 8 adds `signal_context_observations`, separate from general signal candidates.
- Context rows are intended to retain per-phase candidate statistics and value distributions for the saved ignition baseline and compatible completed guided-test phases.
- The general candidate confidence remains unchanged; contextual differences are evidence only and must not infer a vehicle-function label.
- Baseline observations are references, never filters. Do not remove or suppress raw frames, messages, or candidates.
- Do not deploy schema-only or partially implemented contextual analysis as a completed feature. Complete analysis generation, comparison API, tests and UI before deployment.


## Signal context generation and API

- Signal analysis now stores per-candidate context observations for the six settled/transition ignition baseline phases and for completed guided-test phases whose ignition-state mapping is known and whose network, interface and bitrate match the saved baseline.
- Context observations include sample count, unique values, range, change rate and a value-frequency distribution. The distribution is descriptive and preserves context-specific variation.
- `GET /api/analysis/signal-context` returns the latest run's context observations, including distinct supporting training-session count. It is a data API; do not claim the browser UI presents these results until a UI view is implemented.
- Context observations are generated only when a signal-analysis run processes messages. Existing runs are not retroactively populated; rerun signal analysis after deployment to create them.
- Context is separate from general candidate confidence. No automatic vehicle-function labels or confidence inflation.


## Ordered signal evidence (schema version 9)

- Schema v9 adds ordered per-phase measurements to `signal_context_observations`: transition count, first and last observed value, leading stable-run fraction and trailing stable-run fraction. The migration adds columns with neutral defaults and does not alter raw CAN frames or existing context rows.
- Signal-context generation computes these measurements in CAN frame ID order for every candidate and phase. They describe when a value changed within a phase and whether the signal was stable at the beginning or end.
- Binary assessment compares the matching ignition-state baseline with the same controlled phase across independent completed sessions. A repeatable binary-behaviour classification requires matching value distributions, matching ordered edge states, matching transition/no-transition behaviour, broadly consistent stable-run fractions, and an opposite-baseline ending stable for at least 80% of the final phase samples in every supporting session.
- The classification establishes repeatable binary behaviour only. It does not identify a physical switch or function. A correlated signal may be a status flag or a dependent ECU response.
- The function evidence detail table exposes transition count, first-to-last value, leading/trailing stability, supporting sessions, changed sessions and evidence score.
- Context rows from earlier analysis runs receive neutral temporal defaults during migration. Rerun signal analysis after deployment to populate ordered measurements from retained frames.
- Analysis remains automatic after completed guided training and manually stopped managed capture sessions. No CAN capture, training or transmission is initiated by analysis.


## Automatic analysis engine refresh (schema version 10)

- Schema v10 adds `signal_analysis_runs.engine_version`. Historical runs default to engine version 1; new runs use the current engine version declared in `analysis.go` (subsequently advanced as analytical capabilities were added).
- At startup, after resuming any interrupted run, the analysis manager checks whether a saved vehicle baseline exists and whether the latest derived run is older than the current engine. If so, it starts one automatic rebuild from retained CAN frames.
- The rebuild is one-time: the new run records the current engine version, so subsequent restarts do not repeat it. No capture or training is started.
- Future analytical upgrades should increment the engine version when a full reanalysis of retained evidence is required.


## Repeated control-cycle analysis

- Signal-context API rows include the source training protocol. The sequence analyser groups individual-bit observations by candidate, protocol and independent training session.
- For protocols using the repeated baseline/action/observe/return pattern, it checks both repetitions in order: stable exercise baseline, actual transition to the opposite bit state, stable held state, actual transition back, and stable returned state.
- A complete two-repetition cycle is a behavioural candidate within one session. It is classified as a repeatable control cycle only when the complete sequence is reproduced in at least two independent completed sessions.
- A complete cycle does not prove the physical control label. It is particularly useful for stable binary states such as pedal, door and window position flags. Periodic signals such as hazard flashing are not forced into this maintained-state model.
- The function cards and evidence detail panel expose control-cycle classifications, supporting/confirmed sessions, evidence score and explanation.


## Timestamp-aware periodic signal analysis (9 December 2026)

- Schema v11 adds timing fields to `signal_context_observations`: transition interval count, mean, standard deviation, coefficient of variation, minimum/maximum interval and a timing-valid flag. Existing observations receive neutral defaults; CAN frames are not modified.
- Signal analysis engine version was initially advanced to 4 for timestamp-aware periodic analysis and has since advanced to 6. On startup, an existing baseline plus an older engine version triggers one automatic rebuild of derived signal analysis. No capture or guided training is started.
- `signal_context.go` now reads each frame's stored RFC3339Nano timestamp alongside its payload and calculates real elapsed intervals between value transitions.
- Timing evidence is invalidated for missing, repeated or backwards timestamps and for transition gaps over 30 seconds. Periodic classification is currently limited to single-bit candidates with at least four measured transition intervals, a mean toggle interval of 0.1–5 seconds, coefficient of variation no greater than 0.20, and a max/min interval ratio no greater than 1.5.
- The periodic detector currently targets repeated observation phases (`_observed_repeat_1` and `_observed_repeat_2`). It requires both repeats within a session to agree within 25%, then requires at least two independent sessions whose cycle estimates agree within 20% before returning `repeatable_periodic_toggle`.
- The estimated full cycle is twice the mean transition interval (two toggles per full on/off cycle). The API and discovery UI expose periodic classification, estimated cycle, timing variation and supporting sessions. These are behavioural findings, not physical-function labels.
- Current timing uses the stored candump frame timestamps, which are wall-clock timestamps. Strict ordering and gap checks protect against obvious clock discontinuities, but this is not yet a dedicated monotonic timestamp stream. For future CAN/camera correlation and immunity to wall-clock adjustments, consider persisting a monotonic elapsed timestamp at capture time.
- Unit tests cover regular intervals, non-monotonic timestamps, incomplete repeated phases and independent-session replication. The initial v11 periodic-analysis implementation passed GitHub Actions before subsequent pulse and multi-state work.
- This section records the initial timestamp-aware periodic-analysis implementation; see the current discovery-engine section below for later extensions.
- This work is committed and pushed to `feature/unified-capture-controller`, but is not deployed to the Raspberry Pi. The Pi remains on `4b25929...` with schema v8. No physical CAN capture, training or transmission has been started.


## Momentary pulses, multi-state encodings and low-rate signal retention (9 December 2026)

- The signal-context builder now retains observations with as few as three matching frames per phase. This is a descriptive retention threshold only; each classifier applies its own stricter evidence requirements. This avoids silently discarding low-frequency message behaviour before specialist analysis can assess it.
- Momentary pulse analysis applies to the dedicated press-button protocols. It requires a stable released baseline, two separate press phases each containing exactly one binary excursion and return (two transitions), a measured pulse duration of 20 ms to 2.5 s, stable released observations after both presses, and similar pulse durations within the session. A candidate is promoted to repeatable only when the same pattern and similar duration recur in at least two independent completed sessions.
- Pulse duration is derived from the real timestamps between the two transitions in each press action phase. Invalid, missing, non-monotonic or excessively separated timestamps do not produce timing evidence. These findings do not identify the physical control or prove whether the transmitting node is a switch module or ECU.
- Multi-state encoding analysis currently targets the repeated gear-selection protocols and multi-bit candidates. It requires a stable neutral baseline, two complete select/observe/return/returned cycles in each session, the same selected numeric state in both repetitions, and at least two independent sessions per protocol. A candidate is only reported as a repeatable multi-state encoding when at least three distinct numeric states (including baseline) are mapped across at least two protocols, and every included protocol has a consistent state mapping across all its complete sessions.
- The state mapping reports numeric values and protocol associations only. It does not label a value as first gear, second gear or any other physical function; the guided exercise supplies the contextual association, not proof of the underlying ECU signal meaning.
- Discovery cards and the detailed evidence table expose pulse and multi-state findings. No raw CAN frames are removed or modified.
- Analysis engine version is now 6. Deployment with an existing baseline and an older analysis run will automatically rebuild derived analysis once. Schema v11 remains the latest migration; the added pulse and multi-state assessments are computed from stored context observations and do not require another database migration.
- Current implementation is committed to `feature/unified-capture-controller`. The latest code commit is `e8790193fbea9f56f1890e79b5e7453cebd97516`. GitHub Actions push and pull-request workflows both passed Go tests and application build for this commit. The Raspberry Pi remains on `4b25929...` with schema v8; none of this work has been deployed. No CAN capture, guided training or transmission has been initiated.


## Cross-signal temporal relationship discovery (9 December 2026)

- Schema v12 adds `transition_events_json` and `transition_events_truncated` to `signal_context_observations`. The signal-context builder stores timestamped from/to transitions in order. It retains at most 4,096 events per candidate/phase observation; truncated or invalid/non-monotonic timestamp histories are excluded from relationship analysis. Missing timestamps invalidate that observation's timing evidence.
- Cross-signal analysis compares different CAN messages within the same completed training session and phase. It matches distinct signal transitions within a maximum 2-second window; transitions within 25 ms are treated as near-synchronous. Each session needs at least two matched transitions and a consistent dominant direction (at least 80% of its matches).
- Relationships are aggregated by candidate pair across independent sessions. A single-session result remains a candidate. Consistent direction across at least two sessions is marked repeatable when at least 80% of sessions with usable evidence agree. Conflicting directions are explicitly marked inconsistent. Reported delays are temporal associations, not proof of causation or physical-function identity.
- Same-message bit pairs are deliberately excluded from this first cross-message relationship layer to avoid trivially matching bits sampled from the same CAN frame. They may be analysed separately in a future multiplexing/state-group layer.
- The signal-context API returns relationship summaries separately from observations. Raw transition-event arrays are not sent to the browser. Results are cached per completed analysis run; no expensive relationship computation occurs while a run is still processing, and repeated page refreshes reuse the completed result.
- The discoveries page now has a collapsed-by-default “Cross-signal relationships” section with CAN ID/bit pairs, direction, supporting/observed sessions, matched transitions, average delay and evidence status.
- Analysis engine version is now 7. Deployment with the saved baseline and prior analysis version will trigger one automatic derived-data rebuild. Migration v12 preserves existing observations with empty transition histories; the rebuild reconstructs timestamped transitions from retained local CAN frames. No raw frames are deleted or modified.
- Latest code commit: `eb0608b707f77e3b6af27235bc0f780a0c156122`. GitHub Actions push workflow completed successfully; pull-request test and build steps also passed. The Raspberry Pi remains on `4b25929...` with schema v8. This work is not deployed. No CAN capture, guided training or transmission has been initiated.


## Automatic event-related signal groups (9 December 2026)

- Cross-signal relationships are now scoped to individual controlled training phases rather than merged across all phases within a session. This prevents a pair that is related during one control test from being blended with a different test's evidence.
- Every relationship now carries its phase key and the IDs of the independent sessions that support its dominant direction. A direction tie or a lack of a clear majority is explicitly marked inconsistent rather than depending on map iteration order.
- New `signal_groups.go` builds event-related clusters from repeatable relationships only. A group must contain at least three distinct signal candidates, all connected links must be repeatable, and every link in the component must share at least two of the same independent supporting sessions. Relationships from different controlled phases cannot be combined.
- The signal-context API now returns a separate `groups` collection. The discoveries page has a collapsed-by-default “Discovered signal groups” section showing test phase, CAN IDs/bit positions, number of relationships, and common independent-session support.
- Group labels deliberately describe event-related signal clusters, not vehicle functions. Physical-function identification still requires additional evidence and should not be inferred from temporal association alone.
- No new database migration or analysis-engine version is needed for this layer: it operates on the phase-specific relationships derived from the timestamp histories introduced in schema v12.
- Tests cover three-signal group formation, the common-session requirement, phase separation, exclusion of non-repeatable relationships, and phase-specific relationship assessment.
- Latest source commit: `4467d4eb5b97fe2756eded044cba8f0c3671ecba`. GitHub Actions push tests and build passed; pull-request validation was running at the time of this note. Raspberry Pi remains on the prior deployed revision; this work is not deployed. No CAN capture, guided training or transmission has been initiated.


### Temporal roles within event-related groups

- Signal-group members now include descriptive temporal roles derived from their repeatable links: earlier-changing signal, later-changing signal, near-synchronous participant, or mixed timing.
- These roles count relationships within the same phase-specific group and never claim that an earlier-changing signal is the physical switch or causal source. A signal can be an intermediate participant (both earlier and later links), which is shown as mixed timing.
- The group UI now displays the temporal role alongside each CAN ID and bit position. Tests verify a three-signal lead/follow chain and its intermediate mixed role.
- Role enhancement commit: `5677a33580f12512ec29b46750f415b0645850c7`; push workflow test and build steps passed. Pull-request validation was still running. This remains undeployed.


## Baseline-aware event attribution and specificity

- The signal-context API now derives an event-attribution profile for every candidate from retained baseline and completed guided-test observations. No additional capture or database migration is required.
- Attribution compares changed versus observed independent sessions for each controlled protocol. A protocol counts as a negative control only when it has at least two independent observations and the candidate remained unchanged in every observed session.
- Event-specific repeatable classification requires: no observed activity in the saved ignition baseline; complete observations across all three settled ignition states (positions 0, I and II); at least two independent changed sessions in exactly one controlled protocol; and at least two other protocols each observed in at least two independent sessions with no candidate changes.
- A repeatable response in multiple protocols is labelled multi-event-associated. A repeated response without sufficient negative-control coverage is event-associated, not event-specific. Baseline activity takes precedence and marks the candidate background-confounded. Incomplete baseline coverage prevents event-specific attribution.
- The profile also reports protocol-level observed/changed session counts, changed phases, relationship count, signal-group IDs and temporal roles. These are evidence summaries only; no physical function, direct switch identity, ECU source or causation is inferred.
- The Discoveries page includes a collapsed-by-default event attribution table. Vehicle-function cards also summarise how many candidates meet event-specific, event-associated, multi-event or baseline-confounded criteria. These are evidence grades, not definitive physical-function labels.
- Tests cover repeatable positive and negative evidence, baseline activity confounding, incomplete evidence, multi-protocol responses and group/relationship context.
- This layer is computed at API read time from the latest completed signal-context observations. It does not change stored candidate confidence, raw frames or the analysis-engine version, and does not start capture or training.


## Repeatable guided signal-state interpretation

- New `signal_state_interpretation.go` derives generic numeric state mappings from every guided protocol that uses the repeated baseline/action/observe/return/returned phase pattern. It is not limited to gear or single-bit candidates.
- For each candidate, protocol and independent session, the classifier requires a stable single-value exercise baseline; two complete repetitions; an observed stable action-associated state in each repetition; a measured transition from baseline to that state during each action phase; a measured return transition; and a stable returned baseline after each repetition.
- A state mapping is a candidate after one complete independent session. It is repeatable only when the exact same baseline/action numeric pair is reproduced in at least two independent sessions. Conflicting complete mappings are explicitly marked inconsistent and are never promoted to repeatable.
- The classifier uses the existing strict minimum of 20 samples per phase and stable-run/transition checks. It supports individual bits and multi-bit numeric candidates. Low-rate signals without enough samples remain unclassified rather than being guessed.
- The API returns a separate `state_interpretations` collection. The Discoveries page adds a collapsed-by-default “Interpreted signal states” table with CAN ID/bit location, human-readable controlled-exercise title, guided baseline/action labels, numeric state values, independent-session support and reason. Return-phase labels are also included in the explanation. Existing vehicle-function cards also summarise complete and repeatable mappings for their matching exercise.
- Numeric values are not assigned physical meanings. Protocol labels provide the controlled exercise context only; the classifier does not claim the CAN signal is a direct switch input or identify the transmitting module.
- Momentary button protocols retain their dedicated pulse classifier because they use press/after-press phases rather than the maintained-state cycle. Gear multi-state mapping remains an additional cross-protocol layer.
- This is derived at API read time from stored signal-context observations. No schema migration, analysis-engine version change, raw-frame modification, capture, guided training or transmission is required.


## Unified vehicle behaviour hypotheses

- A derived evidence-fusion layer combines baseline/event specificity, repeatable numeric state mappings, momentary pulses, periodic behaviour, multi-state encodings, repeatable cross-signal relationships and phase-specific signal-group temporal roles.
- Each candidate receives an explainable behavioural hypothesis and evidence tier: strong, repeatable, limited, conflicted, confounded or insufficient. Rules are explicit; no arbitrary weighted confidence score is used.
- Strong action-associated signals require event-specific repeatability plus an independently repeatable state mapping, pulse or periodic pattern. This does not claim a direct physical switch input or identify the transmitting module.
- Later-changing group members are described as possible downstream/status responses; near-synchronous members remain shared-event participants. Temporal order is not treated as causation.
- Conflicting state mappings and baseline activity take precedence over positive test evidence. Non-repeatable relationships do not create group-derived behaviour roles.
- The API returns the derived list as `vehicle_behaviour`. It is computed from existing observations and does not alter raw frames, stored confidence, schema version or analysis-engine version.
- This is source-only work on `feature/unified-capture-controller`; it is not deployed to the Pi. No CAN capture, guided training or transmission has been started.


## Live signal validation and user-confirmed interpretation locks

- The validation API exposes candidates from the latest completed analysis and decodes new retained CAN frames using the existing signal decoder. It is receive-only and never starts capture or transmits CAN.
- Live updates are incremental by stored frame ID. The first response seeds the display from the latest 200 frames; later requests return only newer frames, avoiding repeated full-history scans.
- Candidate metadata includes the observed numeric range and field location. Binary indicators are restricted to one-bit candidates, position bars require an explicit increasing numeric range, and multi-state displays require multi-bit candidates.
- User confirmation is stored as a new versioned row in the existing `interpretations` history, with the prior row referenced by `supersedes_id`. Unlocking creates a later history record rather than deleting the previous confirmation.
- The API rejects confirmation unless the candidate belongs to the latest completed analysis. The explicit confirmation flag and display configuration are stored with the record. A lock represents a user-approved interpretation, not an immutable CAN signal or a guarantee against future contradictory evidence.
- Source-only implementation on `feature/unified-capture-controller`; not deployed to the Pi. No physical capture, guided training or transmission has been started.

- The browser validation panel renders one-bit candidates as a live square, continuous-position candidates as a 0–100% bar, and multi-bit low-cardinality candidates as numeric state chips. Position endpoints can be calibrated from the current live value using separate 0% and 100% controls; the raw CAN value remains visible.
- The validation panel polls incrementally by frame ID once per second. It does not poll or replay the full stored frame history after initial seeding. A candidate is confirmed only through the explicit user action; changing or unlocking a confirmation appends a new interpretation-history row.

- Candidate confirmations are keyed to the stable CAN message/network plus field signature (CAN ID, extended flag, start bit, bit length and byte order), not the transient analysis-run candidate row ID. Re-running signal analysis therefore retains the user's confirmation for the same signal field. The API re-seeds its latest-frame display when it detects a newly completed analysis run.


## Live signal activity monitor

- A separate Signal activity navigation page monitors all candidates from the latest completed analysis without requiring the user to select them individually.
- Each candidate displays its current decoded value and a live visual selected by field shape: one-bit square, multi-state numeric display, or proportional bar for higher-cardinality values.
- Candidates are ordered by the frame ID of their most recent observed value transition. The order remains stable between transitions; repeated unchanged frames do not promote a candidate.
- The page includes text filtering and a default-on hide toggle for candidates classified as baseline/background-confounded. Revealing them changes only the display filter; no evidence or raw frames are deleted.
- Each candidate has a Review / confirm action that selects it in the existing versioned interpretation workflow on the Discoveries page.
- The page reuses the existing incremental receive-only validation endpoint and event-attribution API. It does not start capture, transmit CAN, or add a schema migration.
- Implementation is on `feature/live-signal-activity-monitor`, based on deployed revision `789e0ce74f77236d8fc94bc7deb5fb708d1f4cae`. Requires Go tests/build and browser verification before deployment.
