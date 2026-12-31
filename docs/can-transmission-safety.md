# CAN transmission safety policy

Active research remains disabled. Passive capture, bounded analysis and source
retrieval do not grant authority to transmit on a physical CAN bus.

## Approval scope

A successful response is evidence of communication, not proof of safety.
Durable approval must be granted by the vehicle owner/operator through a
trusted local administrative interface, after an explicitly authorised test.
Approval is limited to a verified vehicle identity, ECU identity and firmware,
bus, bitrate, addressing, exact request, allowed diagnostic session and
operating conditions, frequency and expiry/revalidation policy. It is
revocable and is never inherited from an imported knowledge package.

Unknown requests, raw injection, state-changing diagnostics, coding,
actuation, resets, security access and firmware changes are unavailable to
automated research. A model or script cannot grant permission.

## Release gates

- Inventory all physical transmission paths, including existing mileage
  readers, diagnostic endpoints and helper processes.
- Route authorised active operations through one backend enforcement boundary.
- Enforce fresh independently verified operating conditions. Unknown state
  means deny, not stationary. A user confirmation alone is not a speed sensor.
- Require a one-use, short-lived confirmation bound to the exact request for
  first tests. A positive response must not automatically create approval.
- Persist user approval and evidence, with revocation and identity-change
  invalidation. Deny on database or identity verification failure.
- Serialize CAN interface access, enforce bounded rates and durations, and
  restore listen-only mode even on failures.
- Keep research and scripts unable to open physical CAN sockets. Never grant
  direct access to the raw transmitting function.
- Audit attempts, denials, outcomes and approval changes locally, without
  leaking vehicle identifiers or credentials to an external model.
- Test failures, concurrency, stale confirmations, changed vehicle identity,
  revocation, restart and restoration before permitting active research.

Existing diagnostic readings and saved signal definitions are NOT approvals.
Until the enforcement boundary and trusted identity/condition checks exist,
no active research action may be enabled.
