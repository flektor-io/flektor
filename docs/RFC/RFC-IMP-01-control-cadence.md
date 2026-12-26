# RFC IMP-01 · Make validation frequency visible and verifiable

**Proposed · P1 · S · CI and release engineering**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [CI-A01](../analysis/ci-and-documentation-accuracy.md)

## Problem and evidence

The December 26 inventory found no scheduled trigger in the 20 tracked workflows. The [fuzz job](../../.github/workflows/fuzz.yml) sets duration variables but accepts manual dispatch. The [patching policy](../security/patching.md) describes weekly audits. A quiet branch can accumulate review debt without a failing PR.

## Starting point

**First task** — Compare the analysis matrix with the current event blocks, path filters and the last visible run for each workflow. Record external scheduling separately.

**Dependencies** — None.

## Proposal

1. Publish one control table with trigger, selection, accountable role, target interval and link to the latest result. Correct [feature 25](../features/25-testing-and-validation.md) and the [workflow guide](../../.github/WORKFLOWS.md).
2. Propose a weekly read-only dependency audit even without manifest changes. Keep dispatch for recovery. For fuzz, reliability, Windows, telemetry and devcontainer, record an explicit manual or periodic choice with its cost. Leave publication manual, CodeQL managed separately and perf-gates local.
3. Extend existing workflow tests to compare advertised events with parsed YAML. Keep run timestamps outside generated source. Reuse [REL-12](RFC-REL-12-ci.md) for runner timing and [OSS-14](RFC-OSS-14-actions.md) for permissions.

## Acceptance and evidence

Use fixtures for a manifest PR, unrelated PR, manual invocation, missed interval and skipped run. A removed schedule must invalidate the corresponding scheduled claim. A skipped run cannot refresh a success date. For an actual candidate, record SHA, timestamp, conclusion and run ID or mark evidence pending. Compare job overlap and cache hits before removing any repeated work.

## Compatibility and rollback

Trigger changes affect runner minutes and trust boundaries. Obtain owner agreement on cadence before enabling jobs. Revert a schedule independently and label the control manual with a named fallback.
