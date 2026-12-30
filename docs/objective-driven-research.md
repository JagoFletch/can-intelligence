# Objective-driven CAN research (supersedes sequential profiling)

The research daemon is optional, unprivileged and subordinate to core CAN capture, live API, GUI and OLED. No chronological scan or full-database profiling is required or permitted as an automatic default. Historical records are an evidence library.

## Investigation lifecycle

1. Select a specific unresolved signal objective from a persistent queue, prioritising dependency value, usefulness and already available evidence. Check the installed decoder catalogue and earlier investigation conclusions before selecting an objective.
2. Research exact vehicle applicability: Ford Transit Mk8/V363, UK market, 2014 Euro 5, and independently established engine/module/strategy/calibration metadata. Do not guess unconfirmed module identities. Search published Ford-related CAN definitions, source repositories, technical documentation, diagnostic references and comparable platforms; retain actual URLs, revisions, dates, quotations within licence limits, applicability and contradictions. An LLM assertion alone is not a source. External retrieval must be explicitly bounded and read-only, with no local data uploaded to search sites.
3. Create ranked falsifiable hypotheses including bus, identifier, addressing type, frame length, field encoding, bit order, scale/offset/unit, conditions, cited evidence and expected observations. Diagnostic hypotheses are distinct from passive broadcast hypotheses.
4. Use an allowlisted evidence broker for targeted indexed queries: available captures and timestamps, exact identifiers/bus/capture, bounded windows, limited samples and comparisons with known signals. No arbitrary SQL from the model; allow parameterised structured query requests, query deadlines, caps, and abort on protection pressure. Keep raw data local by default. Missing evidence is not negative evidence unless coverage is established. No automatic sequential backfill.
5. Generate isolated local analysis scripts using only exported evidence. Record results, confidence limitations, rejected interpretations and next steps. A script cannot publish its own conclusion or access CAN, hardware, network or databases.
6. Refine hypotheses using additional targeted tests. Ask user for known cluster readings, measurement, or safe controlled stationary tests only where useful. Never demand user interaction just to progress the queue. Pause, defer or select another objective if a required observation is unavailable.
7. Guided experiments record baseline/action/settling windows, with separate actual action markers if needed; capture must be active and evidence coverage checked. No automatic CAN transmission. Active diagnostics require a separately reviewed, explicitly authorised read-only diagnostic workflow, isolated from normal receiver operation. No writes, security access, actuation, coding or fault clearing.
8. Independently validate on additional observations, reference values and negative controls. Require reproducibility, plausibility, documented provenance, correct units and uncertainty. Do not promote solely from LLM verdict or apparent correlation.
9. Publish through a reviewed, bounded decoder registration mechanism, using the existing reusable discovery/widget registry. Mark provisional values and calibration uncertainty explicitly. Never change safety-critical vehicle behaviour or the core code automatically.

## Persistence

Objectives, sources, hypotheses, tests, evidence references, user questions, decisions and validation states are durable records. Store the relevant capture IDs and frame ranges, not duplicates of the entire frame store. Distinguish unavailable, inconclusive, rejected, candidate and independently validated. Preserve the reasoning needed to avoid repeating failed tests.

## Initial priorities

Review existing speed, RPM, odometer, gear, steering angle, fuel and battery/cranking implementations before reopening any objective. Resolve outstanding calibration/validation as needed. Prioritise useful remaining objectives (e.g. battery voltage, DPF regeneration, cruise control, soot load) subject to actual installed definitions and applicability. Example: steering angle discovery used HS 0x010/MS 0x090, a candidate magnitude/direction interpretation and known-angle controlled tests, not a chronological scan.

## Isolation and acceptance

Retain independent daemon, separate database, hard cgroup limits, watchdog, recovery hysteresis, cancellation and resource-aware pacing. Schedule investigation steps rather than batches. No background work during resource pressure; do not upload raw captures, GPS, VIN, mileage or secrets to external providers by default. Before deployment, compile, test the targeted broker, verify resource enforcement and demonstrate normal GUI, receiver and OLED operation with research off, active, suspended and terminated.

The old chronological batch profiler and batch-driven planning path are legacy code, not the active architecture. Do not re-enable them as a fallback. External research, objective scheduling, evidence broker, publication and integration tests require implementation.
