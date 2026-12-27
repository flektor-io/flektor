# Security boundaries and customer payload protection (6, 25)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Keep deployment encryption as the baseline. A customer-key option needs an explicit data model because journal patches, workflow evaluation and searchable fields consume structured values. No change to the candidate is justified solely by this design review.

## Scope and method

Defensive review of declared trust boundaries, redaction, storage encoding and FFI ownership using Get-Content and rg. No exploitation, credential inspection, network policy testing, Linux enforcement run or cryptographic assessment. Private reporting follows [SECURITY.md](../../SECURITY.md).

### Threat model

| Actor or asset | Boundary and residual responsibility |
|---|---|
| Remote caller | Unverified headers require authentication outside loopback (`ARCHITECTURE.md:330`–332). Static or OIDC identity precedes scoped permission checks (`docs/security/control-authorization.md:6`–14). |
| Organization sharing a Host | Trust the operator. Separate processes for mutually untrusted authors. Apply scoped secret allowlists and egress rules within Host policy (`docs/features/28-limitations-and-absent-capabilities.md:36`–42). |
| Workflow controlling a destination | Treat URLs as untrusted input for SSRF policy. Review provider routing through the injected egress port (`ARCHITECTURE.md:193`). A payload codec cannot enforce destination policy or protect data after delivery. |
| Native plugin or Code author | Linux isolated admission and trusted-native consent differ (`docs/security/plugin-trust-model.md:11`–17). Do not infer Linux isolation for Windows, or extend sidecar guarantees to the optional Code VM. Keep Code execution within the trusted author boundary. |
| Database or backup reader | Deployment controls cover durable copies. A Host allowed to decrypt remains trusted. Inventory backup, archive, trace, export and provider copies separately. |

## What works well

The three redaction entry points share a plan (`engine/runtime/src/policy/redaction.rs:317`–327). FFI has separate Host and buffer frees (`apps/loopback/src/ffi.rs:1094`, 1112) and panic containment at 1676. These mechanisms still require correct pointer ownership by callers. The architecture guard restricts unsafe owners (`ARCHITECTURE.md:518`–524).

## Findings

### SEC-A01 Whole-view encryption would disrupt structured journal processing

P2 · Confirmed design constraint · L · High persisted-format and SDK risk.

`hosting/src/storage_postgres_implementation/journal.rs:176`–198 compares decoded JSON views and selects a patch by encoded size. Replacing both inputs with opaque whole-view envelopes would remove field-level comparison. Encrypting only the final journal would leave other copies outside that boundary. `docs/operations/data-handling.md:44`–50 and 97–100 distinguish masking and deployment controls.

If customers require protection from storage readers, prototype an opt-in, versioned envelope for selected payload fields through an established managed key service. Keep routing metadata and explicitly approved search attributes readable. Reject filters over protected fields. Compute existing semantic digests on the canonical logical representation inside the trusted boundary. Do not substitute changing ciphertext for replay identity. Decrypt before evaluation and replay, preserve old key versions through backup expiry, and rehearse rewrapping and unavailable-key recovery. Carry opaque envelopes through Rust and TypeScript with identical fixtures and typed errors. Explicitly decide whether plaintext may reach workers and logs.

Verify with synthetic values across current views, patches, archives, restore and projections. Compare replay digests before and after rotation, check search restrictions and measure patch fallback rate. Reject deployment if a missing key can cause a side effect before recovery.

## Already decided or rejected

[REL-16](../RFC/RFC-REL-16-linux-sandbox-evidence.md) already owns Linux enforcement evidence. Server-side archive encryption (`docs/operations/archive-retention.md:6`) and specific token protection do not imply general payload encryption. Redaction is already documented accurately.

## Open questions

Must customer keys protect against storage readers only, or also the Host operator? The latter would require moving evaluation outside the current trust boundary.
