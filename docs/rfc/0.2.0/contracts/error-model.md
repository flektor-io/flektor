# Errors, delivery and safe debugging

[Registry by scope and code](error-registry.md) · [Rust owner](../../../../sdk/rust/src/client/mod.rs) · [TS owner](../../../../sdk/typescript/packages/core/src/errors.ts)

Preserve the public Rust FlektorError variants and TS FlektorError class. Use code(), category()
and retryable() in Rust and code, category and retryable in TS. Compare scope, version and code
together. Resolve flags from that exact catalog. A terminal workflow error belongs in the result.
A failed decode after commit cannot turn a completed execution into an unsent request.

| Condition | Rust path | TS path | Delivery and action |
| --- | --- | --- | --- |
| Invalid configuration | HostConfigError or composition source | strict preflight finding | not_sent, fix field before retry |
| Invalid definition load timeout | — | INVALID_INPUT | not_sent, use an integer from 1 through 30,000 ms |
| Definition load waiter deadline or shared ceiling | — | FLEKTOR.HOST.WORKFLOW_LOAD_FAILED, retryable | not_sent, inspect loader availability and retry the same selector when ready |
| Missing binary feature | capability diagnostic | CAPABILITY_UNAVAILABLE | not_sent, choose supported profile |
| Invalid action | structured INVALID_INPUT | same engine code | correct oneof before retry |
| Caller stopped waiting | preserve CANCELLED when supplied | CANCELLED | inspect handle, never infer cancellation of run |
| Deadline elapsed | preserve DEADLINE_EXPIRED | same known code | check phase and receipt after dispatch |
| Lost write response | contextual transport cause | deliveryState outcome_unknown | reconcile original command first |
| Stale revision | preserve conflict envelope | preserve conflict envelope | refresh state and decide new intent |
| Corrupt whole read | typed invalid response | ENGINE_INVALID_RESPONSE | discard partial bytes, retry only same immutable version |
| Unknown remote code | retain original envelope | opaque code plus unknown classification | default to no automatic retry |
| Workflow failed | ExecutionResult.error | result.error | expose terminal status and avoid output decoding |

## Category mismatch reproduced

The engine registry contains FLEKTOR.WORKFLOW.CIRCUIT_OPEN with category rejected, retryable
false and terminal true. The current TS category union omits rejected. The constructor asserts
a narrower type over the registered value. Run from sdk/typescript with Bun.

```ts
import { FlektorError } from "./packages/core/src/errors.ts"
const e = new FlektorError("FLEKTOR.WORKFLOW.CIRCUIT_OPEN", "fixture", undefined,
  { scope: "engine" })
console.log(e.category, e.retryable, e.terminal) // rejected false true
```

PR 26A preserves the existing TS category union **and** the observed runtime value. Do not
map rejected to unknown on the old property, widen that union or change JSON serialization.
Existing exhaustive switches must still compile. Document the historical mismatch on category
and migrate every new example to the exact projection. Keep the old property for this release.

Generate ContractCategory from unique registry categories plus unknown. Export the TS type
and an accessor function contractCategory(error: FlektorError): ContractCategory at the root.
In Rust expose FlektorError::contract_category(&self) -> ContractCategory with a non-exhaustive
enum in the client facade. Map by (contract version, scope, original code) before any fallback.
The accessor is pure. Reuse the catalog, preserve the input and return unknown for any unrecognized
tuple. Do not trust a remote category override. For a known rejected error return rejected,
retryable false and terminal true. Preserve registered flags for all other known tuples.
Unknown values never grant automatic retries. Test all 361 rows plus each dimension changed
individually. Add no enumerable field to the legacy error. Never infer delivery from category.

## Safe details

Return only an allowlisted field path, phase, code, delivery state, safe IDs, counts and capability.
Use a stable high-level message. Keep typed causes internally. Never serialize headers, raw
provider text, URLs with credentials, secret values or captured bodies in an error. Exercise
synthetic markers through structured logs, errors, events, traces and denied scope queries.
Explicit data capture must honor scope, byte limit and level before emission. If cleanup fails
also, retain the primary failure and report a separate safe cleanup diagnostic.
