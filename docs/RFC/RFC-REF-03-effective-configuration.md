# RFC REF-03 · Keep normalized limits explicit at runtime construction

**Proposed · P2 · M · Contracts and Runtime**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

[LimitSet::normalize](../../engine/host-api/src/domain/workflow/limits.rs) consumes a set,
checks contradictory values and returns a set with nested budgets clamped. For example,
a transport ceiling of 1,000 bytes can reduce a requested 5,000-byte view and its child
state and value budgets to 1,000. An event budget below the resulting view fails validation.

[Runtime configuration](../../engine/runtime/src/config.rs) validates a normalized clone.
That proves the input is acceptable but does not identify the value ultimately installed.
Some consumers may already normalize at construction. A discarded clone alone is insufficient
evidence of an enforcement defect. The maintenance risk is that requested and effective
values have the same type at boundaries where using the wrong one matters.

## Decision and boundaries

[IMP-13](RFC-IMP-13-effective-limits.md) owns the worked examples and public-facing fixtures.
Use its landed cases when available. Do not recreate its guide or expose a new option.
[SDK-13](RFC-SDK-13-consumer-profiles.md) owns consumer profiles. This proposal asks whether
a private construction boundary can eliminate ambiguity or duplicate normalization.
Keep one implementation of the domain rules. Retention policy and transport-specific limits
are separate types and remain outside this change.

## Implementation sequence

1. **First task** — Trace defaults, overrides and final consumers for an embedded Host,
   a server and a reconfigured runtime. Start at EngineRuntimeConfig and the
   [Host builder](../../hosting/src/host/builder.rs). Record the order of merging defaults,
   validating, clamping and installing limits. Show requested and observed values using
   a test fixture. Stop if a single existing boundary already covers these paths cleanly.
2. If ambiguity remains, prototype an internal constructor that accepts the final owned
   LimitSet and returns the normalized value. Use a private wrapper only where it prevents
   a demonstrated misuse. Keep the public validator callable without mutating user input.
   Preserve existing mode selection, error mapping and the order of rejected constraints.
3. Install the effective value only after all checks succeed. Invalid reconfiguration must
   leave the previously installed set intact. Keep the requested configuration available
   wherever round-trip serialization or inspection currently exposes it. Do not store two
   copies per execution for diagnostics.
4. Compare the [engine artifact](../../engine/runtime/src/contract_engine/artifact.rs) and
   existing option inventory against the baseline. If a path actually enforces the wrong
   value, split that behavioral correction into a reviewed fix before the refactor.

## Acceptance and evidence

Run the LimitSet normalization tests and add a table that checks equality after a second
normalization, valid parent increases, overlarge children, invalid event/view ordering, equal
backlog thresholds and unchanged observation versus enforcement modes. Exercise the same
fixture through the public builder and the internal runtime path. Compare serialized requested
settings, effective limits at the decision point and stable error classification.

Accept the change only if it removes a documented duplicate conversion or makes an invalid
internal call impossible. Record normalized-clone counts on the selected paths and confirm
that repeated workflow starts do not perform new configuration work.

## Compatibility and rollback

No public field, schema, feature flag, default or generated SDK change. Check
[feature 24](../features/24-versioning-compatibility-and-contracts.md) before crossing a crate
boundary. Revert the construction change independently of the public examples and tests.
