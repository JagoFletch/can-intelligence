# Autonomous research agent: primary product direction

The research agent is a persistent background investigator, not primarily a chatbot. The existing read-only CLI bridge is a provider/tool-loop prototype, not the production interface.

## Architecture
- Go scheduler with durable SQLite research state (separate from capture writes), restart recovery, deduplication, cancellation, one analysis job at a time, CPU/temperature/load-aware backoff and daily provider request budget. Disabled until configured; no automatic paid fallback.
- Provider adapter with structured tool calls; preserve raw provider errors, pause on quota or loss of connectivity. Never send keys, unrestricted logs, or full capture databases to providers.
- Research records: hypotheses, evidence references (interface, capture/session ID, frame bounds), scripts and hashes, execution results, candidate tests, validation results, decoder proposals and publication history.
- Local worker: agent authors Python or SQL analysis. Export bounded read-only capture slices to an isolated worker; no live DB mount, network, CAN devices, host credentials, unrestricted shell or writable host paths. Enforce wall-clock timeout, memory/CPU/process/output/disk limits outside the generated script. Fail closed if isolation cannot be established. SQL must use read-only authorisation and progress/time limits; no ATTACH, extensions or writes. Do not rely on prompt instructions or source inspection for isolation.
- Local computations produce compact structured summaries for the LLM. Store scripts, inputs, results and provenance for reproducibility. Never give generated code the privileges of the main application.
- Research queue: rank hypotheses by expected information gain, cost and available evidence. Candidate user tests specify stationary vehicle prerequisites, instructions, baseline and experiment windows, expected changes, duration, safety constraints and success criteria. Human starts/cancels physical tests; use existing passive activity session controller, never transmit CAN frames.
- Research dashboard: agent state, pause/resume, budget, outstanding physical tests, active investigation, evidence, failed hypotheses, completed discoveries, optional chat.
- Automatic publication: only declarative passive decoders, after deterministic validation on independent captures or controlled tests. Validate interface, CAN ID, DLC, byte/bit bounds, endian/sign/scale, plausible range, freshness, multiplexing and conflicts. Keep unverified candidates separate. Use existing discovery registry and reusable GUI widget catalogue; no generated application code executed for publication. Record provenance and support rollback. Label provisional and verified signals distinctly; never treat inferred signals as authoritative for safety-critical vehicle control.

## Milestones
1. Persistent queue/state and deterministic bounded read-only data exports, unit tests.
2. Isolated script execution with adversarial tests (network, filesystem, resource limits and device access).
3. Background scheduler and free-provider budget, checkpoint/recovery tests.
4. Candidate physical-test UI and passive capture orchestration.
5. Validation and automatic discovery registration with widget selection.
6. Optional chat and MCP over the same restricted tools.

No milestone should require the user to copy terminal output for normal research. Existing capture and mileage functions must continue when the agent is offline or paused. Test on HOME/vcan before VAN. No automatic modification of core Go source, deployment, diagnostic transmission, or vehicle actuation.


## Persistent service control and empty states

Show a clearly labelled Automatic discovery enable/disable switch at the top of the Research Centre in every state. Persist the desired state across reboot and HOME/VAN transitions; default to disabled on first installation until configured and explicitly enabled. Display actual worker state separately from desired state. Disable immediately prevents new jobs and provider requests, cancels active analysis and agent-owned test sessions safely, and checkpoints pending work; do not stop the ordinary CAN receiver, mileage logger or user-owned sessions. Retain published discoveries, evidence and queued tests. Re-enable resumes eligible work without duplication.

When enabled but no eligible frames or insufficient evidence exist, display:
> Gathering information
>
> This service automatically gathers and analyses vehicle data in the background. Once enough information has been collected, it will quietly investigate potential signals and add new discoveries here. Occasionally, suggested tests may appear here to help verify new discoveries.

Do not show this state for configuration errors, exhausted quotas, offline provider, worker faults or explicit disablement. Give each a truthful short status and actionable reason where appropriate. No manual refresh or capture start is required for ordinary background research; use incremental frame watermarks and eligibility checks, not repeated full database scans. Avoid LLM requests while idle. Keep existing discoveries and pending tests visible when waiting for more data.


## Foundation-first research and portable discovery catalogue

Prioritise independently verifiable vehicle speed, odometer, RPM and ignition, then signals that unlock downstream investigations. Seed the knowledge base with existing validated discoveries; classify noise locally alongside research. Keep one active investigation; park blocked hypotheses. Binary switches are not inherently easy to identify in uncontrolled captures.

Store portable, versioned declarative decoder records with make/platform/model/year range, market, engine/transmission where relevant, network and bitrate, CAN identifier and frame format, DLC, bit positions, endian/sign/scale/offset/units, multiplex conditions, freshness, evidence and validation status. Record module family, diagnostic address, hardware/engineering part number, software strategy, calibration identifiers and firmware revision where actually known. Distinguish transmitting module from diagnostic module and mark attribution unknown unless supported by evidence; broadcast CAN IDs alone do not establish module identity. Store module inventory independently and reference it from discoveries. Matching module identifiers alone must not establish compatibility.

Design a separate community catalogue with JSON schema, optional DBC export, versioned GitHub releases and reviewable contributions. Import as candidate definitions, check exact compatibility and validate against local passive data before activating. Never import executable scripts, active diagnostic commands or arbitrary code. Preserve source, version, evidence, licence, conflicts, rollback and confidence. Contributions are explicitly opt-in and previewed; no VIN, serial numbers, GPS, mileage history, raw capture data, credentials or private vehicle identifiers in public records. Module identification may be supplied by user-imported diagnostic reports; any future active identification is separate, explicitly authorised and stationary only. Do not automatically publish to GitHub or treat remote catalogue content as instructions.
