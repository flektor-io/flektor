# `@flektor-io/authoring`

This package is a pre-release compatibility alias for the incubating
[`@flektor-io/sdk/unstable/authoring`](../sdk/README.md) entry point.
Use the SDK subpath for new consumers. The alias is retained only until the first registry release.

Experimental, in-process TypeScript functions for building and evaluating Flektor workflow
documents. This package depends on `@flektor-io/sdk`; the SDK does not depend on this package.
Its interface can change before the authoring design stabilizes.

```ts
import { createAuthoringTools } from '@flektor-io/authoring';

const tools = createAuthoringTools({
  allowedOperations: ['core.mapping', 'core.end'],
  maxAttempts: 3,
  tokenBudget: 32_000,
});

const operations = tools.listOperations({ area: 'core' });
const example = await tools.getExample('linear');
const validation = await tools.validate(example.result, 'V3');
```

Applications can expose `tools.invoke` through their own model protocol. The package creates no
listener, endpoint, control operation, or wire message. The application remains responsible for
review and any later workflow registration. No authoring function registers a workflow in the
application's production Host.

### Semantic definition comparison

`compareDefinitions(base, target, options)` converts two authoring documents through the Rust engine
and returns the versioned semantic diff shared with the private Wasm utility and CLI. The result includes
compatibility classes and a suggested version bump. Those classifications do not move registrations
or change execution pins. Values are redacted by default, including values in edge conditions; set
`includeValues: true` only for trusted local review and provide `sensitivePaths` for values that must
remain redacted. Inputs are bounded to 1 MiB each, and detailed changes default to 500 with a maximum
of 10,000 plus a `truncated` marker. The result shape is defined by
[`definition-diff.schema.json`](../../../../contracts/1.0.0/schemas/definition-diff.schema.json).

`structuralDiff` remains a separate, value-free JSON structure view with no semantic compatibility
classification. Use it for structural inspection; use `compareDefinitions` to review workflow
behavior before publication.

The default allowlist is the available authoring catalog minus shell, Docker, Kubernetes, SSH, and
Python operations. An explicit allowlist and the read-only host profile are intersected. Document
size, node count, attempt count, and token budget have bounded defaults. The host profile carries
only names and policy data; the functions receive no secret values.

### Host authoring profile

`buildAuthoringProfile` copies connection-profile, messaging-resource, subscription, and egress names
from the Host options already held by the application. Operations, secret aliases, the build timestamp,
and a node ceiling are explicit application inputs. It never scans configuration values for secrets;
secret aliases are supplied by the application. Exact egress origins are omitted unless explicitly
requested, and the builder normalizes them to HTTP(S) origins without userinfo.

```ts
import {
  buildAuthoringProfile,
  createAuthoringTools,
} from '@flektor-io/authoring';

const profile = buildAuthoringProfile(hostOptions, {
  operations: ['core.mapping', 'FLEKTOR.SQL:QUERY'],
  secretAliases: ['orders-key'],
});

const tools = createAuthoringTools({
  hostProfile: profile,
  allowedOperations: ['core.mapping', 'FLEKTOR.SQL:QUERY'],
  allowedProfileAreas: ['operations', 'connections'],
});
const profileForThisRole = tools.getHostProfile();
```

`allowedProfileAreas` controls both returned profile fields and profile-based validation checks, so a
session cannot infer an unapproved connection, messaging, secret, or egress name from diagnostics. The
default exposes no profile areas. Rust applications can use
`AuthoringProfile::from_host_options(&host_options, AuthoringProfileBuildOptions::new(catalog_digest))`
or `AuthoringProfile::builder(catalog_digest)` and pass the resulting value to
`validate_semantic_with_profile`. The shared value contract is
[`authoring-profile.schema.json`](../../../../contracts/1.0.0/schemas/authoring-profile.schema.json).

The profile is local application data. This package does not serve it; an application that shares it with
a trusted tool uses its own transport and role policy.

`validate` reports the levels actually run. V1 checks JSON and limits, V2 runs SDK structural
preflight, V3 checks catalog schemas and references, and V4 calls an application-provided Host
validator. An unavailable requested V4 is reported as skipped and is never a success. Diagnostics,
explanations, diffs, and simulation summaries omit input values. `simulate` uses the SDK's native
test session, fixture handlers, and virtual clock; it does not call model providers or connector
services. The SDK may load its native runtime asset on first use, subject to its cache and network
configuration. Host validation is bounded to five seconds. The evaluation harness bounds model
adapter calls to 60 seconds by default (configurable up to five minutes) and passes an abort signal.

The default catalog loads the shared versioned `operation-catalog.json`, generated from all 22 core
descriptors and 24 operations across the 15 first-party connectors. It includes input/output schemas,
limits, effects, stable errors, and schema-valid examples. `catalogCoverage.operationsWithoutInputSchema`
is empty for the current catalog. The twelve pattern examples come from the same source file. The
evaluation harness accepts an application-owned model adapter; it does not choose a provider or call
a model in CI. The checked-in 100-task corpus can be replayed with a recorded adapter and fixtures.

For a local two-model baseline, install the models in Ollama first, then run
`FLEKTOR_AUTH00_REPORT=/absolute/path/baseline.json bun run baseline:ollama`. The runner uses only
`http://127.0.0.1:11434`, refuses to pull a missing model, and evaluates `qwen3:8b` and `qwen3:30b`
sequentially with the same prompt and decoding settings. Its report includes the complete records;
keep that file outside the repository because it contains model prompts and responses.

### Operation-specific schemas

`buildAuthoringSchema(operations, options)` creates a deterministic JSON Schema for the selected
catalog operations. It keeps the shared document definitions, fixes each node's operation to one
catalog name, and applies that operation's input schema. Unknown operation names are rejected.
The generated full schema and this builder use the same operation catalog as the Rust SDK.

```ts
import { buildAuthoringSchema } from '@flektor-io/authoring';

const schema = buildAuthoringSchema(['core.mapping', 'core.end'], {
  decoderCompatible: true,
  maxDepth: 64,
  maxRefDepth: 8,
});
```

The `decoderCompatible` profile removes local `$ref`s and `$defs`. Its schema nesting bound is
`maxDepth` (default 64, maximum 128); reference expansion is separately bounded by
`maxRefDepth` (default 8, maximum 16). Schema branches beyond either bound become rejecting
schemas. This can reject deeply nested documents, so choose a bounded operation subset and validate
the finished document with `validate`. No model provider has been tested for `oneOf`, `$ref`,
`additionalProperties`, or this inlined profile.

Sizes are UTF-8 bytes of compact `JSON.stringify` output from the current generated catalog:

| Schema                                                        | Operations |   Bytes |
| ------------------------------------------------------------- | ---------: | ------: |
| Full catalog schema                                           |         46 |  58,518 |
| Core authoring subset (`mapping`, `end`, `delay`, `for_each`) |          4 |  23,309 |
| Core subset, inlined with depth 8                             |          2 | 244,081 |

An operation input schema that permits additional properties continues to permit them in the derived
schema. The builder mirrors the catalog validator instead of tightening the operation contract.

### Decision table coverage analysis

`analyzeDecisionTableCoverage(asset)` runs the Rust coverage analyzer over a versioned decision-table
asset. It reports gaps, overlaps, and bounded-analysis truncation using rule IDs and partition indexes;
it does not include condition values. The analyzer is intended for offline validation before an
application stores a digest-pinned asset, because the Host does not currently validate asset payloads
when a workflow is registered. Its region and comparison budgets are fixed by the Rust owner.

```ts
import { analyzeDecisionTableCoverage } from '@flektor-io/authoring';

const report = analyzeDecisionTableCoverage(asset);
if (report.truncated) {
  // Review the asset manually; an incomplete analysis is not proof of coverage.
}
```

The function requires the packaged Rust authoring Wasm utility and raises
`DECISION_TABLE_COVERAGE_UNAVAILABLE` when that utility is absent. The shared fixture contract is
[`decision-table-coverage.json`](../../../../contracts/1.0.0/fixtures/decision-table-coverage.json);
the behavior and limits are described in [feature 18-04](../../../../docs/features/18-04-decision-table.md).
