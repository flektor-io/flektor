# Compatibility, versioning, and contracts

The Rust SDK, Plugin SDK, and TypeScript SDK first publish as `0.1.0`; wire and persisted
contracts remain at `contracts/1.0.0`. Package versions and contract versions have separate
compatibility gates. Unpublished package shapes and pre-release aliases are not retained for
compatibility. Public artifacts follow the [versioning policy](../reference/versioning-policy.md).

## Contract owners

| Surface | Canonical source | Validation |
| --- | --- | --- |
| Rust SDK API | `sdk/rust/` (`flektor-sdk`, packaged directly by Cargo) | `./scripts/check.sh api` and `semver` |
| Rust domain and port API | `engine/host-api/` (`flektor-contracts`, historical source-directory name) | `./scripts/check.sh api` and `semver` |
| Rust Core API | `engine/core/` (`flektor-core`) | `./scripts/check.sh api` and `semver` |
| Rust Runtime API | `engine/runtime/` (`flektor-runtime`) | `./scripts/check.sh api` and `semver` |
| Rust Host API | `hosting/` (`flektor-host`) | `./scripts/check.sh api` and `semver` |
| Plugin SDK API | `plugins/api/` | `./scripts/check.sh api` |
| Host-free kernel API and `kernel.v1` profile | `engine/core/src/kernel/`, `contracts/1.0.0/profiles/kernel.v1.json`, and `contracts/1.0.0/schemas/kernel-profile.schema.json` | `./scripts/check.sh api` and `./scripts/check.sh contracts` |
| TypeScript API | `sdk/typescript/packages/` | `./scripts/check.sh contracts` and TypeScript SDK checks |
| JSON schemas and shared fixtures | `contracts/1.0.0/` | `./scripts/check.sh contracts` |
| Generated operation catalog and operation-specific authoring schema | Operator descriptors, the pattern fixture, `authoring.schema.json`, and `scripts/internal/generate_operation_catalog.py` | `./scripts/sync_generated.sh --check --only operation-catalog,contracts` |
| Authoring profile contract | `contracts/1.0.0/schemas/authoring-profile.schema.json`, Rust authoring API, and TypeScript authoring package | `./scripts/check.sh contracts`, `api`, and `generated` |
| Protobuf | `contracts/1.0.0/proto/`, `transport/proto/`, and `hosting/proto/plugin/` | `./scripts/check.sh proto-breaking` |
| Native bridge C ABI | [`native-bridge-abi.json`](../../contracts/1.0.0/native-bridge-abi.json), loopback header, and `apps/loopback/src/ffi.rs` | `cargo test -p flektor-app-loopback --test contract_documentation`; `./scripts/check.sh contracts` |
| WIT support status | `plugins/host/wit/node.wit` and `contract.json` `nativeSources.wasmWit` | `./scripts/check.sh contracts`; Wasm WIT remains unsupported in the 0.1.0 SDK |
| Generated SDK and contract digests | `sdk/metadata/generated/generated-manifest.json` | `./scripts/check.sh generated` |
| HostOptions and runtime config | Rust registry, `sdk/metadata/inventory/host-options-inventory.json`, and versioned schemas | `./scripts/check.sh generated` and `contracts` |

Generated outputs are never canonical sources. Update the owner and run the matching generator from
[`scripts/README.md`](../../scripts/README.md). The generator check fails when checked-in output or
its digest is stale.

SEC-07 adds the JSON Schema profile annotation `x-flektor-classification` and static authoring
diagnostics. The annotation is metadata; it does not change payload validation or runtime execution.
Its label grammar and the diagnostics are recorded in the authoring contract fixtures. DataFrame
schema version 5 adds the optional `asset` source form and decimal CSV columns with explicit
precision and scale; the existing inline and artifact forms remain valid. A pinned source checks
the canonical asset descriptor digest and the nested artifact digest independently. The catalog-
aware Core guardrail validation method is additive; the existing catalog-free method remains
available. Refresh the Core and SDK API baselines and the operation-catalog contract when changing
these sources.

The semantic authoring comparison is an additive SDK and CLI surface whose serialized result is
versioned by `contracts/1.0.0/schemas/definition-diff.schema.json` and shared through
`contracts/1.0.0/fixtures/authoring-definition-diff.json`. A workflow ID mismatch uses the stable
`WORKFLOW_ID_MISMATCH` validation error code. The schema and fixture are canonical contract sources
and are included in the generated contract bundle.

Semantic validation reports `catalog_digest_mismatch` at `profile.catalogDigest` when an authoring
profile is pinned to a different operation catalog than the validator uses. The shared
`validation-diagnostics.json` fixture records the stable error and its documentation reference.

## Review requirements

The TypeScript managed Host's `defineHostOperator`, `HostOptions.hostOperators`, and
`Flektor.hostOperatorMetrics()` are additive SDK API. Host operator descriptors travel only in the
private native bridge startup JSON and existing PortBridge v1 request/reply; they do not add a
versioned contract field or native ABI symbol. Operator kind, numeric `major.minor.patch` version,
input/output schemas, and effect declaration contribute to the existing execution identity pin.
Handler implementation code remains process-local and is not pinned, so behavior changes require a
version bump.

The additive expression-valued version and detached-call fields advance the built-in
`WORKFLOW_CALL` descriptor schema to version 3. Its execution identity digest changes with that
schema; live executions continue to follow the normal operator identity comparison and migration
policy.

Managed SDK creation also has an additive `in_process | process` isolation option. It belongs to the
Rust and TypeScript SDK creation APIs, not HostOptions, the Control protocol, or the native C ABI.
Process mode uses the target-specific executable and private versioned startup protocol recorded in
the native-host inventory; an unavailable executable fails creation instead of changing modes. The
additive Rust `SessionTransport` option (`InMemory` by default, `Loopback`) is likewise a builder
choice for `in_process` sessions, not a HostOptions field, protocol message, or C ABI value; the
default serves the Host without listeners.

Treat these changes as compatibility-sensitive:

- The stable TypeScript `Workflow.validate` API accepts resource limits and authoring validation
  options; catalog-injected validation remains on the testing surface and must not expose internal
  `OperationCatalog` types through the stable declarations.
- public items, trait requirements, feature names, feature defaults, and re-exports;
- JSON fields, protobuf fields and numbers, WIT resources, C ABI symbols, and error codes;
- workflow digests, canonical serialization, persisted execution state, journal records, and
 plugin descriptors;
- shared-core envelopes, generated declarations, contract versions, and SDK package contents.

The typed-identifier migration keeps durable identifiers as transparent JSON strings and preserves
legacy values during deserialization. Typed stream and execution-state projections retain the
existing JSON keys; verify those sources with the `api` and `contracts` suites when their Rust
contracts change.

### Application operator failure codes

Managed TypeScript Host operators may return stable `APP.*` failure codes. The Runtime retains a
safe application code in `NodeFailure.details.applicationCode` while keeping the typed
`NODE_FAILED` code for engine state and timeline classification. Retry filters and `retryIf`
expressions use the application code. For a terminal execution result, the Host uses that code as
the error envelope's wire code. The existing error envelope contract represents codes without a
catalog entry with `category: unknown` and false `retryable`, `terminal`, and `pausable` flags;
operator retry classification is applied inside the Runtime before the terminal envelope is
created. The shared `error-envelopes.json` corpus fixes this behavior for `APP.*`: clients preserve
the application code and `details.applicationCode`, while deriving the same unknown classification
from the error catalog. The safe suffix is bounded to 128 ASCII letters, digits, dots, underscores,
or hyphens. This additive code namespace does not add a protobuf field or alter the error envelope
shape.

The Rust typed operator adapter maps input decoding failures to the existing
`FLEKTOR.OPERATOR.INVALID_INVOCATION` code and reports the serde path in structured error details.
It uses `FLEKTOR.OPERATOR.INVALID_OUTPUT` when a typed output fails JSON serialization. These codes
are stable plugin SDK errors; no protobuf field or serialized contract shape changes.

Before the first SDK publication, Control scope changed from the draft `{namespace, environment}`
shape to explicit `{organization, project, environment}` fields. Draft clients and request fixtures
must be rebuilt with a complete current scope; the Host rejects the old fields and does not list the
draft contract digest in `compatibleWith`. Organization `local` inherits Host-wide operator policy;
other organizations start with an empty operator allow-set. This pre-publication change has no
wire-format dual-read path or persisted-state migration.

`EXECUTION_STATE_INVALID` is the stable engine error for a persisted execution snapshot whose typed
node status cannot be decoded. Valid `state.statuses` JSON remains available as a derived snapshot
projection; runtime decisions use `ExecutionView.nodes`.

The expression time-zone database is embedded and versioned with engine semantics. Updating its IANA
data requires advancing `ENGINE_SEMANTICS_VERSION` and refreshing the daylight-saving vectors;
operators never consult the host's time-zone database.

Canonical JSON uses recursively UTF-8-byte-sorted object keys and ECMAScript number rendering.
Negative zero serializes as `0`, integral floating-point values omit a trailing decimal part, and
integer values outside `±9,007,199,254,740,991` are rejected before hashing so Rust and TypeScript
cannot silently fingerprint different rounded values. Fingerprint identifiers use the versioned
`sha256:` prefix. The shared number profile fixture is
`contracts/1.0.0/fixtures/canonical-json-number-profile.json`; it records accepted canonical bytes
and rejected unsafe integer inputs for both language implementations. Component fingerprints remain
stable when a consumer enables `serde_json/preserve_order` and `serde_json/arbitrary_precision`;
their owner test runs with both features unified together. Other digest types keep the encoding
defined by their typed contract.

Persisted `ExecutionView` and `ExecutionHeader` JSON records require the top-level integer field
`schema_version`; readers reject a missing value instead of inferring the current version. The current PostgreSQL execution schema requires version 1. A local pre-1.0 snapshot that omits the
field is intentionally incompatible and must be regenerated or explicitly converted before reading;
pre-release formats have no dual-read guarantee.

Before the SDK 0.1.0 publication, Code's common command and notification journal moved from generic
`extensions_state` JSON values into the typed top-level `workflowExtensionState` field of
`ExecutionView`. The journal arrays retain their entry shape; opaque bytes now serialize as base64.
Graph execution views retain their prior JSON bytes. This pre-release storage change has no
dual-read path: local snapshots containing the earlier Code journal must be regenerated before
being opened by the new build. The Code worker task contract remains byte-shape compatible.

Also before that publication, the PostgreSQL schema started again from one clean file per module.
There is no conversion: the migrator reports a schema of an earlier build and does not change it, so
development databases must be recreated. In the new schema, a journal event can hold only the changes
against the previous one; the serialized `ExecutionEvent` that callers receive does not change. After
the first publication, published migration files are immutable.

These constants govern different records and handshakes:

| Constant | Governs | Current value |
| --- | --- | --- |
| `NORMALIZED_SCHEMA_VERSION` | The `schema_version` on normalized execution views, headers, and runtime jobs | `1` |
| `DURABLE_CONTROL_SCHEMA_VERSION` | The `schema_version` on durable control records | `1` |
| `EVENT_SCHEMA_VERSION` | The `event_schema_version` on timeline entries | `1` |
| `DURABLE_SCHEMA_VERSION` | The `durable_schema_version` advertised in the engine contract artifact | `2` |

`DURABLE_SCHEMA_VERSION` does not version the `ExecutionView` JSON record; that record uses
`NORMALIZED_SCHEMA_VERSION`. `MIN_DURABLE_SCHEMA_VERSION` and `MIGRATION_BARRIER` accompany the
engine-artifact value for durable-engine negotiation. `MIN_DURABLE_CONTROL_SCHEMA_VERSION` and
`DURABLE_CONTROL_MIGRATION_BARRIER` govern the control-record migration chain. The constants are
retained because each has a reader or writer in `flektor-runtime` or `flektor-contracts`.

The contract bundle's `compatibleWith` list identifies earlier contract digests a Host accepts during
worker negotiation. SDK 0.1.0 is the first registry release and has no earlier published digest.
SDK-11 changes the pre-release TypeScript package inventory without changing wire shapes, so the
bundle retains the previous draft digest `sha256:4920ce31cf1cd4b2b219c356b189dcd303a0702a782c8df1b702727d1d0d0d0b`
for clients built against that inventory. Future releases may retain reviewed earlier digests when
their wire shapes remain supported. This list does not enable reads of older persisted execution
records.

Execution operator pins use the `sha256:flektor-operator-identity-v1:` digest prefix. They persist
the config and output schema shapes and the operator requirements needed to classify a live change
after restart. This pin shape is a pre-publication format; it has no dual-read compatibility with the
earlier whole-descriptor digest shape.

Before the first 1.0 publication, the cache capability requirement was corrected to use the
versioned cache schema digests. This changes the `flektor-cache` package fingerprint from
`sha256:d659b1abe19d7ff5efa38165b555262229376ef1c86ec95d228254344e67900f` to
`sha256:0e943a5573be6d897ec46bfd27f8597526ad38dba95b2d528af12d5f7ae0b87d`. Existing local package
pins and lockfiles must be regenerated; the Host does not accept the old pin as an alias.

Before the first 1.0 publication, the input schema of `core.end` was corrected to accept any terminal
output, as the engine does. This changes the identity of the `END` operator, whose schema version is now
3. A development database with executions that started before this change must be recreated, or those
executions must be re-pinned.

Before the first 1.0 publication, LANG-01 activates the previously accepted but inactive
`nodes[].policies.cache` behavior. The authoring schema keeps existing string `condition` values and
widened `key` to deterministic JSON expressions; added policy fields are optional. Existing nodes
without these fields keep their canonical digest. New durable attempt fields `source` and `cache`
are optional and default to absent when old records are read. Managed SDK Hosts default
`HostOptions.nodeCachePolicy` to `"on"`; setting it to `"off"` preserves the previous execution
behavior during the compatibility window. This is a pre-publication behavior and schema update; it
does not add a dual-read requirement for released 0.1.0 SDK artifacts.

## Replay export artifact

`ControlService.ExportReplay` and `flektorctl execution export-replay` return a versioned
`flektor.replay-export/v1` artifact containing `sourceWorkflow`, an `execution` snapshot, and the
ordered `events`. The CLI wrapper also records `historyComplete`; an offline check rejects an
incomplete history before classifying a proposed target. Treat the artifact as a diagnostic input,
not as persisted execution state or an instruction to migrate a live execution.

`flektorctl workflow check-replay --replay <artifact.json> --target <workflow.yaml>
--target-version <version>` uses `flektor_sdk::testing::check_replay` to validate the event sequence
and summarize the migration class and blockers. It never applies a migration. External target pins
cannot be resolved without a Host registry and policy, so the result reports them as unresolved.
The current reader accepts artifacts up to 4 MiB and requires complete event history.

Before changing one of these surfaces:

1. Identify its canonical source and every consuming package.
2. State whether the change is additive or breaking and update the relevant contract or baseline.
3. Add or update a shared fixture and tests at the owning boundary.
4. Regenerate checked-in outputs using `./scripts/sync_generated.sh --write` with the narrowest
 applicable scope.
5. Run the contract-specific checks and inspect the generated diff.

Adding optional attributes to an existing `RuntimeEvent` does not change its field shape or advance
`EVENT_SCHEMA_VERSION`. Readers already treat the attributes map as an extensible object; new event
attributes remain additive and existing events without them keep their current meaning. Update the
observability attribute catalog and fixture when introducing exporter-visible event attributes.

Do not preserve a removed pre-release API through hidden aliases, duplicate wire fields, or legacy
packages. Do not add dual-read behavior unless the public contract explicitly requires it. A format
change after publication follows the [compatibility promise](../reference/versioning-policy.md#compatibility-promise).

## Stable error behavior

Keep typed errors internally. External boundaries may map them to protocol statuses, JSON, or
strings, but must preserve stable codes and classifications. Error messages must not disclose
secrets or request values. The workspace error scanner and fixture suites check this behavior.

## Doc-hidden port methods

`StateStorePort::apply_touched` is a doc-hidden, additive method with a default that calls `apply`
and keeps only the entries the mutation wrote or removed, so existing adapters keep working and
the public API snapshots do not change. Its result type, `StateTouched`, is not serialized and no
protocol field, error code, or revision rule changes. An adapter that overrides it must match
`apply` in atomicity, compare-and-set behavior, revision numbering, and errors; the shared state
conformance suite checks that agreement. A peer-visible form (a port-bridge capability and a wire
response) would be a new contract and needs this review.

`QueueObservationSnapshot::oldest_backlog_age_ms` is a doc-hidden method in `flektor-contracts` that
Host readiness and runtime admission call to select one backlog from collected observations. It adds
no type, serialized field, metric, or error code and leaves the public API snapshots unchanged.
Readiness diagnostics, admission state, and failure handling stay with each caller
([REF-04](../RFC/RFC-REF-04-backlog-assessment.md)).

## Shared start values in node snapshots

Before the first publication, `ExecutionSnapshot::event` and `ExecutionSnapshot::context` changed
from `JsonMap` to `Arc<JsonMap>`, the type that `ExecutionView` already uses for both. Code that
reads them, or that calls `ResolvedInput::event` and `ResolvedInput::context`, does not change. Code
that builds the snapshot wraps the maps. The type is not serialized, so no persisted or wire format
changes.

## Public Rust API snapshots

`api/public-api/` contains snapshots for the six published Rust packages: `flektor-contracts`,
`flektor-plugin-sdk`, `flektor-core`, `flektor-runtime`, `flektor-host`, and `flektor-sdk`, across
their supported feature combinations.
`api/compatibility-baseline.json` records separate Rust API and protobuf compatibility references;
`api/semver-baseline.txt` mirrors only the Rust API reference. Before the first publication,
`./scripts/check.sh semver` validates that state and prints an explicit skip because no released Rust
API exists yet; the exact Rust API snapshots remain enforced by `./scripts/check.sh api`. The
protobuf gate selects its own checkpoint with `--surface protobuf`. After publication, both
references change to the same immutable `v0.1.0` tag and the Rust SemVer comparison runs against the
released API. API checks compare snapshots without updating them; use the documented generator only
when an intentional API change is reviewed. Run the full workspace checks before completing a
contract change.

The owner selected the consolidated main commit `9986c0e620de6d4097f93bc5b175d41b7fe45f23`
as the common pre-publication checkpoint for Rust and Protobuf. Each surface still
has its own selector and check. This explicitly replaces historical Rust checkpoint
`1c435cbad62ee2afcb9c312cd5705bae3d877520` and protocol checkpoint
`6be0817a9d3f933423812c21e854c5c5801128e7`. The old objects predate the consolidation.
The current gates cannot establish compatibility across changes between those snapshots
and the consolidated tree. Preserve that distinction in release evidence.

The checkpoint is not part of the history of `main`. The tag `baseline/changelog-v0.1.0` keeps the
object reachable, so keep that tag until `v0.1.0` is published. Fetch all branches and tags before
both checks. A missing checkpoint blocks validation. Never move the
baseline to the candidate automatically. After publication both selectors must reference
the actual immutable release tag.

The consolidated tree includes the current Control protocol changes to schedule targets, the explicit organization and
project scope fields, and `BatchSelector.pinned_workflow_version`. In particular, `ScheduleRecord`,
`CreateScheduleRequest`, and `UpdateScheduleRequest` use `ScheduleTarget`; `Scope` uses
`organization` and `project` with `environment`; and `BatchSelector` uses
`pinned_workflow_version`. These draft fields have no legacy aliases or dual-read guarantee before
the first publication.

Offline authoring validation adds public Rust report fields for `levels_run`, diagnostic
`suggestions` and `docs`, plus `AuthoringProfile` and `ValidationLevel`. These additions are
additive; diagnostic codes and paths remain stable contracts. The TypeScript SDK and CLI expose the
same semantic level through the Rust authoring implementation.

SDK-11 adds `RuntimeBuilder::with_decimal_expressions` to the public Rust SDK so composition roots
can disable service-only `$decimal` expressions for runtime profiles. The method defaults to enabled
for compatibility; profile-aware compositions set it explicitly, and the public API snapshots record
the additive method. It changes no workflow, Host protocol, or native bridge contract.

The experimental authoring profile is a versioned names-only value. Its shared schema is included in
the 1.0 contract bundle and compatibility baseline; Rust public API snapshots cover the profile builder
and its related types. Secret aliases and the exact operation allowlist come from the application.
TypeScript sessions return and validate only the profile areas authorized for that session. The profile
has no endpoint, control operation, or protocol message.

Before the first 1.0 publication, JSON Schema Profile v2 adds the `date`, `uuid`, `email`, `ipv4`, and
`ipv6` formats alongside `date-time` and `uri`. Existing valid schemas keep their canonical bytes and
schema digests; schemas using these formats can now compile and validate. This does not add coercion or
change the shape of the versioned contract. Values that need conversion must be normalized explicitly
in a workflow node before validation.

Before 1.0 publication, the `flektor.decision-table/v1` asset format adds multiple ANDed operators
per cell, cell negation, OR alternatives for a rule, and typed input arrays with containment
operators. Existing assets retain their canonical payloads and digests. The operation-catalog schema
also allows a generated example to carry a referenced asset payload alongside its workflow pin; the
example generator derives the pin digest from that payload.

Before the first 1.0 publication, workflow authoring adds optional `guardrails`,
`nullComparisonMode`, and `decisionContract` fields to `workflow`, plus the optional node annotation
`costlySubjectCall`. Missing fields and the default `false` annotation are omitted from canonical
serialization, preserving existing workflow digests. Declared values participate in the digest so
replay uses the same rule set, null semantics, decision contract, and authoring metadata as the
registered definition. New diagnostic codes and the `strict_null_operand` expression code are
additive. Decision-table coverage reports are offline diagnostics over the existing pinned v1 asset;
they do not change that asset format or evaluation behavior.

Before the first 1.0 publication, workflow authoring adds an optional top-level `functions` array.
Each declaration carries a qualified name, application-selected version, arity, and optional JSON
Schema arguments and result; declarations participate in canonical workflow digests. `$call`
diagnostics and `expressionFunctionResults` are additive contracts. A memo entry contains `callKey`,
`name`, `version`, and `result`; `callKey` is SHA-256 over the canonical `[name, version, args]`
tuple. Successful values are attached to the durable journal event that consumed them, or appended
as an additive `expression_function_results_recorded` event after the node start that resolved them,
and replay uses those values without invoking application code. Older events deserialize a missing result array
as empty, and new events omit an empty array. Definitions and journal entries that do not use
application functions retain their existing serialized bytes.
