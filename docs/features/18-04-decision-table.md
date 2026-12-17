# Decision table connector

## Summary

`flektor-decision-table` is an official, private connector package. Its `decision-table` SDK feature
evaluates the `FLEKTOR.ASSET:DECISION_TABLE` operation in process. The connector has no capability
requirement; the Host resolves the pinned asset through Core's `AssetResolverPort` and exposes it
to the connector through the neutral plugin `ResourceResolver` contract.

The handler verifies the canonical SHA-256 digest before parsing or evaluating the asset. Missing
assets, digest mismatches, invalid tables, type errors, multiple matches, and limit violations have
stable `FLEKTOR.DECISION.*` error codes.

## Asset format

An asset uses the versioned `flektor.decision-table/v1` format:

```json
{
  "format": "flektor.decision-table/v1",
  "hitPolicy": "first",
  "inputs": [
    { "name": "age", "type": "integer" },
    { "name": "country", "type": "string", "optional": true }
  ],
  "outputs": [{ "name": "tier", "type": "string" }],
  "rules": [
    {
      "id": "adult",
      "when": { "age": { "gte": 18 } },
      "then": { "tier": "standard" }
    },
    {
      "id": "minor",
      "when": { "age": { "lt": 18 } },
      "then": { "tier": "restricted" }
    }
  ],
  "default": { "tier": "unknown" }
}
```

Supported column types are `string`, `number`, `integer`, and `boolean`. Conditions support
`eq`, `ne`, numeric `lt`, `lte`, `gt`, `gte`, `in`, closed numeric `between`, and `exists`.
Conditions within a rule are combined with AND; an input omitted from `when` is a wildcard.
Expressions and unknown fields or operators are rejected. Required inputs must be present, optional
inputs may be absent, extra inputs are rejected, and every rule/default must provide every declared
output with its declared type.

Cells can combine up to eight operators with AND. `eq` must be the only operator in its cell. A cell
can also use `{"not": <cell>}`; nested negation and negated `{"exists": true}` are rejected, and a
missing optional input never matches a negated cell. A rule's `when` can be an array of up to 16
condition maps. The rule matches when any map matches, while conditions inside each map still use
AND. Evaluation stops at the first matching alternative, so each rule is reported once.

Input columns can also use `{"type": "array", "items": "string" | "integer" | "boolean"}`.
They support `contains` for one item, `containsAny` for a non-empty list, and `containsAll` for a
non-empty list; both lists are limited to 64 values. Input arrays are limited to 1,000 items. Scalar
columns reject containment operators, and array columns reject scalar comparison operators.

```json
{
  "id": "eligible-customer",
  "when": [
    {
      "age": {"gte": 18, "lt": 65},
      "segments": {"containsAny": ["employee", "premium"]},
      "status": {"not": {"eq": "suspended"}}
    },
    {
      "age": {"between": [18, 24]},
      "segments": {"contains": "student"}
    }
  ],
  "then": {"eligible": true}
}
```

The table still uses its pinned v1 asset format. The generated operation catalog's decision-table
example includes this asset payload separately from its workflow pin, with a digest calculated from
the canonical payload.

## Host registration and invocation

Register the asset payload at its immutable ID and version in the Host's `AssetResolverPort`. Pin
the operation to that asset's digest, calculated as `sha256:` plus the lowercase SHA-256 digest of
the canonical JSON payload. The Host adapter resolves `asset:<id>:<version>` before invoking the
connector and supplies `{ "digest": "sha256:…", "payload": {…} }` through `ResourceResolver`.
The connector recalculates the payload digest and checks it against both the Host envelope and the
workflow pin. If no matching asset is registered, invocation returns
`FLEKTOR.DECISION.ASSET_NOT_FOUND`.

```json
{
  "id": "scoreRisk",
  "operation": "FLEKTOR.ASSET:DECISION_TABLE",
  "input": {
    "asset": {
      "id": "risk",
      "version": 1,
      "digest": "sha256:<canonical-payload-digest>"
    },
    "values": { "age": 42 }
  }
}
```

`first` returns the first matching rule in asset order. `unique` rejects a second match with
`FLEKTOR.DECISION.MULTIPLE_MATCHES`. `collect` returns all matching rule IDs and output objects in
asset order. When no rule matches, the result uses `default`, or `null` when no default exists:

```json
{ "matched": ["adult"], "output": { "tier": "standard" } }
```

## Offline coverage analysis

`analyze_decision_table_coverage` in the Rust `flektor-decision-table` connector API, the experimental
`@flektor-io/authoring` API `analyzeDecisionTableCoverage`, and
`flektorctl workflow validate-decision-table-asset <asset.json>` inspect an asset before
registration. The analyzer partitions numeric and integer inputs at rule boundaries, enumerates
boolean and finite equality values, and uses bounded representatives for the remaining supported
input regions. It reports `decision_table_gap` and `decision_table_overlap` with rule IDs and
partition indexes; it never includes candidate values from production data.

Analysis is capped at 10,000 regions and 1,000,000 condition checks. Reports retain at most 16
regions per finding and 64 finding groups. An unsupported partition or exceeded limit returns only
`decision_table_coverage_truncated`; it does not claim complete coverage. The shared cases live in
`contracts/1.0.0/fixtures/decision-table-coverage.json` and run through Rust, the private TypeScript
authoring Wasm binding, and the CLI. The current Host asset resolver has no registration-time analysis hook, so the owning
application calls the offline analyzer before storing a pinned asset. The evaluation path and its
latency are unchanged.

## Limits, errors, and evidence

The evaluator accepts at most 10,000 rules, 100,000 total cells across rules and alternatives, 16
alternatives per rule, eight operators per cell, 64 inputs and values, 64 outputs, 1,000 collected
matches, 1 MiB per value, and a 4 MiB encoded asset. It rejects limits before rule evaluation and
checks cancellation and deadlines at least every 256 rules. Integers compare exactly as `i64`;
decimal numbers must be finite. Evaluation has no clock or random input, so a pinned asset and input
produce the same result on replay.

Stable domain errors are `FLEKTOR.DECISION.ASSET_NOT_FOUND`,
`FLEKTOR.DECISION.ASSET_DIGEST_MISMATCH`, `FLEKTOR.DECISION.ASSET_INVALID`,
`FLEKTOR.DECISION.MULTIPLE_MATCHES`, `FLEKTOR.DECISION.INPUT_TYPE_MISMATCH`, and
`FLEKTOR.DECISION.LIMIT_EXCEEDED`. Cancellation and deadline failures retain the common operator
codes.

Implementation lives in `connectors/decision-table/src/{config,definition,evaluation,provider}.rs`.
The Host asset bridge is in `engine/runtime/src/adapters/plugin/connector.rs`. Unit tests cover the format,
operators, policies, digest, limits, cancellation, deadline, and replay. The profile suite at
`connectors/decision-table/tests/promotion.rs` verifies Host resolution, missing assets,
digest mismatches, hit policies, limits, cancellation, and replay. The playground exercises the
same in-process evaluator with a registered neutral resource.

## First-party release package

The private package `flektor-connector-decision-table-provider` under
[`connectors/decision-table/provider`](../../connectors/decision-table/provider/Cargo.toml)
wraps the in-process connector in `flektor-decision-table-sidecar` for all six native targets, as
declared in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The
deterministic evaluator remains in `flektor-connector-decision-table`; the wrapper owns only generic
sidecar startup and release metadata. The package matrix and release evidence are tracked in.
