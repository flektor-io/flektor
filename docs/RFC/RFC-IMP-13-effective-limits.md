# RFC IMP-13 · Explain requested and effective resource limits

**Proposed · P2 · S · Contracts and SDK documentation**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PROD-A01](../analysis/product-scope-and-complexity.md)

## Problem and evidence

The [limits implementation](../../engine/host-api/src/domain/workflow/limits.rs) caps view size by transport, state by view and each value by state. An oversized child can be accepted with a lower effective value. Other combinations are rejected. A reader increasing only the child may see no effect.

## Starting point

**First task** — Use normalization_clamps_every_nested_budget_to_its_parent as the source of a worked example and trace which options are exposed in each supported composition.

**Dependencies** — None.

## Proposal

1. Show requested value, controlling parent, effective result and remedy. Use 1,000 transport bytes and 5,000 requested child bytes in a domain fixture. Label internal fields separately from consumer options.
2. Contrast that example with event_bytes below the normalized view and equal warning and pause thresholds. Explain why validation fails and display the default five-minute and thirty-minute settings.
3. Place examples next to existing [consumer profiles](RFC-SDK-13-consumer-profiles.md). Link to the option inventory for advanced settings. Use the owning normalizer for tests rather than duplicating it in each SDK.

## Acceptance and evidence

Verify ancestor clamping, a valid increase of the entire chain, invalid event size and reversed thresholds. Confirm examples use real names for each exposed SDK option. A changed default must make the example comparison fail.

## Compatibility and rollback

Documentation and fixtures only. No new flag, diagnostic wire field or default. Remove examples that cannot be tied to a supported public profile.
