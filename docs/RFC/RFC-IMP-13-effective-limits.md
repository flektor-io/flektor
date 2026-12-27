# RFC IMP-13 · Explain requested and effective resource limits

**Implemented · P2 · S · Contracts and SDK documentation**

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

## Implementation record

Recorded on 2026-12-27. Commit `cfd4f2dd12d74e4002b61b4f4ff2f37f5d45f284`, `tree_digest`
`sha256:acf7d1c9fb9f37f3bae3c5f597468c872d2046cae0ee49ea15999eb89d3f8509`, Rust 1.100.1, Linux x86-64.
Documentation, one test and its fixture changed. No product code changed.

- [Requested and effective resource limits](../getting-started/resource-limits.md) holds the examples,
  next to the quickstarts of each consumer profile.
- `sdk/rust/tests/effective_limits.rs` compares the guide and its fixture with `LimitSet::normalize`,
  `HostOptions`, the current defaults and the `limitSet` schema of `HostOptions`.

| Command | Result |
| --- | --- |
| `cargo test -p flektor-sdk --features runtime --test effective_limits` | 10 passed, also after the rebase |
| The same test with `DEFAULT_BACKLOG_WARN_AFTER_MS` set to 300001 | 1 failed, as required |
| `./scripts/check.sh affected --docs flektor-sdk` | Passed before the rebase, without debug symbols |
| TypeScript `Flektor.create` with a locally built bridge | Valid limits ran, `eventBytes` below `viewBytes` returned `INVALID_INPUT` |

The full `./scripts/check.sh` suite is left to CI for the pull request head.

Observed and not changed, because this RFC adds no behaviour:

- Host startup reports `hostConfig.runtime` for both rejected combinations, without the reason.
- A `limits` object without `mode` uses `observe`, although an omitted object is enforced.
- The Rust SDK exports `LimitSet` and does not export the type of its `mode` field.
- With `timelineAppendEntries: 1` and `mode: "enforce"`, a TypeScript run of the quickstart workflow
  did not finish within 25 s.
