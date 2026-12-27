# Architecture and maintainability (1, 14)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

A small duplicated compensation selector is a better candidate for consolidation than another large module split. Keep the distinct state transitions visible.

## Scope and method

Compared [the prior analysis](code-quality-memory-and-simplification.md), CQ and ARCH dispositions against current control handlers using rg and Get-Content. python -B scripts/internal/check_source_concentration.py reported 13 recorded files at a 2,500-line threshold. No compiler reachability or new workspace duplication measurement.

## What works well

[ARCH-03](../RFC/RFC-ARCH-03-module-cohesion.md) lines 79–94 explains why transaction ordering and lifecycle state machines stay together. [ARCH-04](../RFC/RFC-ARCH-04-internal-boundaries.md) lines 70–80 records removal of 90 internal re-exports and follow-up dead items. Preserve the public SDK facade and inward dependency direction. In particular, remote I/O stays outside Core and connector authoring remains independent of concrete providers. The three largest tracked Rust files by physical lines in this checkout are tests. Raw size is a poor proxy for production coupling.

## Findings

### ARCH-A01 Two paths independently derive the same compensation list

P2 · Confirmed · S · Medium behavioral risk.

`engine/runtime/src/engine/control/commands.rs:504`–530 and 1239–1261 both traverse completion order backwards, find a body by index, match its ID to a descriptor, skip missing with entries and serialize the node into TryCompensationState. Failure and cancellation could diverge if one path later changes descriptor handling. Cancellation also marks pending steps failed and checks finally eligibility at 1220–1238. Those actions have distinct semantics.

After [COR-A01](correctness-and-determinism.md), extract only the pure list construction into a private function borrowing the existing state. Keep error assignment, scheduling and cancellation in their respective owners. Compare both callers for two valid handlers, missing descriptors and an out-of-range index. Require identical serialized lists without a second intermediate collection.

## Already decided or rejected

[CQ-3](../RFC/RFC-CQ-3-duplication-and-dead-code.md) deliberately keeps independent reference models and differing public protocols. Its closing measurement used a reconstructed scanner. This finding concerns two production paths with the same representation. No new dead-code claim. [ARCH-05](../RFC/RFC-ARCH-05-repository-boundaries.md) defines the threshold for repository separation.

## Open questions

Should future descriptor validation continue skipping incomplete entries or reject them before execution? Preserve current behavior during any extraction.
