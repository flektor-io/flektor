# Credit decision engine adoption review

Reviewed against `d06dd1a0` on 2026-11-29. The working tree had unrelated uncommitted changes in
`engine/` and `hosting/` (tenant egress work) that this review does not depend on. This is a source
and documentation review; no new measurement was run. Priorities are reviewer estimates, not
measured capacity limits.

## Question and intended use

Can Flektor be the engine behind an existing real-time credit-risk decision service? The service
runs risk policies: each policy calls data-science models, credit bureaus, and internal APIs,
transforms and validates their answers, applies rules and formulas, and returns a decision. The
cost of rewriting policies is out of scope: the question is whether Flektor can do the same work,
and what is missing.

Flektor is **not** meant to reproduce the existing engine's semantics. The goal is outcome
equivalence: the same business decisions, protections, and records, expressed with Flektor's own
graph, expression, and operator model. Where the existing engine has an implicit or dynamic
behavior, this review prefers the explicit Flektor form and records the difference as a deliberate
choice rather than a gap.

### Workload inputs

These inputs were provided by the service owner and are not measured by this review:

| Input | Value |
| --- | --- |
| Average volume | About 10,000 evaluations per hour (about 3 per second) |
| Peak volume | More than 50 evaluations per second (batch chunk and file executions) |
| Largest policy | More than 100 activities |
| External payloads | 10 KB to 100 KB per bureau or model response |
| Engine latency budget | Under 200 ms at p99, excluding external call time |
| Templates in use | Paths plus conditional and iteration blocks; no arbitrary script |
| Deployment | Kubernetes, horizontal pod scaling and instance-size changes |
| Durability | None: executions are not persisted; definitions and caches are read from MySQL and Redis Cluster |

### Capabilities Flektor should own

The service owner selected three business capabilities that Flektor should offer as generic,
first-party features instead of leaving them to application code. A follow-up source check found
that two are already available and one is partly available:

- **Result reuse:** return a previous result of the same workflow version when the relevant part
  of the input matches. Available by composing the Cache connector (AD-04).
- **Service tokens:** obtain and cache machine-to-machine tokens. HTTP `token_exchange` handles the
  internal non-OAuth2 token service (AD-05).
- **Decision log:** one record per execution with selected, masked fields per node. Partly
  available in the terminal trace; the missing parts are [AUD-01](../RFC/RFC-AUD-01-per-node-trace-capture.md)
  (AD-06).

Automatic enabling, degrading, and disabling of a policy version based on its error rate stays an
application concern. This review proposes how the application builds it on Flektor outcomes.

## Verdict

Functionally, Flektor covers what the existing engine does. Most features are native or
compositions of native features; four business features need application operators or new Flektor
features. Flektor is **not ready** for this workload today, for two reasons:

1. **Latency at this size is unproven and likely over budget.** A policy of more than 100 nodes,
   with 10–100 KB outputs, at more than 50 evaluations per second, is outside every recorded
   measurement. The closest records exceed the 200 ms budget (see AD-01).
2. **The distributed native runtime lacks required features.** The prebuilt runtime used by the
   TypeScript SDK does not include in-process HTTP, data validation, decision tables, decimal
   arithmetic, or OTLP telemetry, and has no musl build (see AD-02 and AD-03).

The RFCs that follow this review are listed in the
[credit decision adoption series](../RFC/README.md#credit-decision-adoption-series).

Flektor's semantics can reduce the node count of a policy: mapping, condition, formula, and
routing steps that are separate activities in the existing engine become expressions inside the
input of the node that consumes them, or `when` predicates on edges. How many of the 100+
activities collapse this way is not established. It is the main lever on AD-01 and must be
measured on real policies before any capacity work.

## The existing engine

The existing service is a small Node.js API with one execution endpoint. A policy version is a set
of activities with:

- `dependencies` that must all complete before an activity starts;
- `onComplete` and `onError` lists computed at run time from templates, which route to named
  activities and override dependency joins;
- input and output templates that read the request, earlier activity results, and the error;
- a response equal to the output of the **last activity to finish**.

Activity types are HTTP requests, schema validation with type coercion, mapping, decimal formulas
with explicit scale and rounding, inline lookup tables with nested and/or/not conditions and a
unique-match rule, service-token acquisition, a cached-result lookup, and two circuit-breaker
checks. The circuit breaker is per policy version: a version is enabled, partially enabled (counting
successes), or disabled until an expiry, and transitions on error and success counters against
stored thresholds. Each execution emits one log per activity with masked fields and one unified
execution log with waves, latencies, and per-activity field selection.

## Deliberate semantic differences

| Existing behavior | Flektor form | Why the Flektor form is preferred |
| --- | --- | --- |
| Routing lists computed at run time by templates | Static `edges` with `when` predicates over node outputs | Validation can check reachability, cycles, and endpoints before registration; the graph can be digested and diffed |
| `onComplete` launches targets regardless of their other dependencies | Joins are declared with `from.all`; alternatives with `to.any` | One readiness rule; no hidden override of declared dependencies |
| Error routing by template over the error | Failure edges filtered by `errorCodes`, `httpStatuses`, `transportKinds`, and `domainCodes`, first match wins, optional default | Routes depend on stable typed classes, not error text |
| Response is the last activity to finish | Explicit `END` node with class `http` | The response does not depend on completion order |
| Mapping, condition, and formula activities | Expressions in the consuming node's input, or `$switch`/`$if` and edge predicates | Fewer nodes, fewer commits, and less view copying per execution |
| Implicit type coercion during validation | Explicit conversion (`$toNumber`, `$toString`) before `FLEKTOR.DATA:VALIDATE` | Coercion is visible in the definition and in the trace |
| Lookup tables passed inline with each request | Decision tables registered as versioned assets and pinned by digest | Rules are reviewed and versioned apart from the request; replay uses the same table |
| HTTP client errors thrown for any non-2xx status | Envelope `{statusCode, headers, body}` plus `failOn` for statuses that are errors | Status handling is explicit per call |
| One retry on selected network errors | Node retry policy filtered by transport kind, with `acknowledgeDuplicateEffects` for at-least-once calls | The duplicate-effect risk is recorded in the definition |
| Version circuit breaker inside the workflow | `workflow.policies.circuitBreaker`, with admission before node scheduling, terminal outcome recording, and per-dependency `circuitBreaker` node policies | Version protection is workflow policy; dependency protection remains node policy |

## Capability mapping

Status values: **Native** (available today), **Composition** (native features combined),
**Operator** (application `APP.<area>:<operation>` handler), **Gap** (Flektor work needed).

| Business need | Flektor approach | Status | Finding |
| --- | --- | --- | --- |
| Parallel calls and joins | `edges`, `from.all`, `to.any` | Native | — |
| Conditional routing | Edge `when` predicates, `MATCH` | Native | — |
| Failure routing | Filtered `failed` edges | Native | — |
| Response with status code | `END` class `http` | Native | — |
| Templates (paths, conditionals, iteration) | `@event`, `@node`, `@context`, `$if`, `$switch`, `$map`, `$filter`, `$merge`, `$pick` | Native | — |
| HTTP calls to bureaus and models | `FLEKTOR.HTTP:REQUEST` | Native in Rust; sidecar in the prebuilt runtime | AD-02 |
| Schema validation | `FLEKTOR.DATA:VALIDATE`, Flektor JSON Schema profile v2 | Composition | AD-07 |
| Decimal formulas with scale and rounding | `$decimal` (base-10, 34–38 digits, nine rounding modes) | Gap in the prebuilt runtime | AD-02, AD-08 |
| Lookup tables | `FLEKTOR.ASSET:DECISION_TABLE`, or `$find` over a constant | Composition | AD-12 |
| Service tokens | HTTP `token_exchange` with JSON/form request and provider's bounded in-process token cache | Native | AD-05 |
| Result reuse | Cache connector `get`/`set` around the workflow body, keyed by a hash of selected input fields | Composition | AD-04 |
| Version protection | Admission guard and outcome recording in the application | Operator | AD-09 |
| Dependency protection | Node `circuitBreaker` policy | Native, with storage limits | AD-10 |
| Masked per-node logging | Workflow `sensitiveData`, redaction policy, `LogSink` | Composition | AD-06 |
| Unified execution record | Stateless execution audit, result trace | Gap for succeeded inputs and field selection | AD-06 |
| Distributed tracing to the existing APM | W3C trace context, OTLP exporter | Gap in the prebuilt runtime | AD-02, AD-11 |
| Secrets from the platform vault | `secret-env` resolver over injected environment variables | Native | — |
| Stateless horizontal scaling | `durability: stateless` (default) | Native | AD-01 |
| Batch correlation identifiers | `@context` values supplied at start | Native | — |

## Findings

| ID | Finding | Priority | Effort | Follow-up |
| --- | --- | --- | --- | --- |
| AD-01 | Latency for 100+ node policies is unproven and likely over budget | Blocker | L | [PERF-10](../RFC/RFC-PERF-10-large-workflow-stateless-benchmark.md), [PERF-11](../RFC/RFC-PERF-11-host-operator-cost-under-load.md), [PERF-12](../RFC/RFC-PERF-12-large-workflow-commit-costs.md), [PERF-13](../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md), [PERF-15](../RFC/RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md), [PERF-16](../RFC/RFC-PERF-16-single-task-stateless-execution.md), [AUTH-05](../RFC/RFC-AUTH-05-graph-compaction-diagnostics.md) |
| AD-02 | The prebuilt native runtime lacks required features | Blocker | M | [SDK-05](../RFC/RFC-SDK-05-service-runtime-profile.md) |
| AD-03 | No musl runtime target | High | S–M | [SDK-01](../RFC/RFC-SDK-01-musl-native-runtime.md) (blocked), [SDK-06](../RFC/RFC-SDK-06-reference-container-deployment.md) |
| AD-04 | Result reuse is available by composition | Low | S | [LANG-01](../RFC/RFC-LANG-01-node-result-cache-policy.md) (follow-up 2026-12-01) |
| AD-05 | Internal service tokens use a non-OAuth2 JSON endpoint | Low | S | [CONN-09](../RFC/RFC-CONN-09-http-token-exchange-authentication.md) (implemented 2026-12-03) |
| AD-06 | Trace lacks succeeded inputs and per-node field selection | High | M | [AUD-01](../RFC/RFC-AUD-01-per-node-trace-capture.md) |
| AD-07 | Validation has few formats; conversion is explicit | Medium | S | [CONN-05](../RFC/RFC-CONN-05-validation-profile-formats.md) |
| AD-08 | Decimal arithmetic is opt-in and untested for this workload | Medium | S | [SDK-05](../RFC/RFC-SDK-05-service-runtime-profile.md); formula check |
| AD-09 | Version protection needs a shared workflow-level design | Medium | S | [LANG-03](../RFC/RFC-LANG-03-workflow-circuit-breaker.md) |
| AD-10 | Node circuit-breaker storage does not fit stateless Redis Cluster | Low | M | [LANG-03](../RFC/RFC-LANG-03-workflow-circuit-breaker.md) adds a separate workflow-level shared store; node-level storage remains unchanged |
| AD-11 | Trace and log integration with the existing APM | Medium | S | [SDK-05](../RFC/RFC-SDK-05-service-runtime-profile.md) WP4 |
| AD-12 | Lookup tables become registered assets with limited conditions | Medium | S | [CONN-06](../RFC/RFC-CONN-06-decision-table-conditions.md) |

### AD-01 — Latency for 100+ node policies

**Evidence:**

- The [stateless runtime review](stateless-runtime-performance-and-memory.md#measurements)
  recorded single-caller chain latencies of 127.2 ms at 64 nodes and 348.5 ms at 128 nodes, with
  `persist` growing faster than linearly (SP-01, SP-02).
- [PERF-08](../RFC/RFC-PERF-08-stateless-execution-path.md) since removed the polling floor and
  several copies. Its final [load session](measurements/2026-11-23-perf-08-stateless-macos.md),
  under a 500 requests/s overload with 1 KiB outputs, recorded p50 of 194 ms at 10 nodes, 750 ms at
  20 nodes, and 3.5 s at 40 nodes, and 54.9 MB allocated for one 20-node execution. The p50 slope
  remains super-linear in node count.
- No record covers more than 40 nodes under concurrency, 10–100 KB outputs per node, or a
  non-overloaded rate such as 50–100 evaluations per second.

**Confidence:** verified for the recorded numbers; inferred that a 100+ node policy exceeds the
200 ms p99 budget at the target peak, because the required measurement does not exist.

**Impact:** This decides adoption. View size grows with node count and output size, and the
recorded costs grow with view size.

**Proposal:**

1. Convert two or three of the largest real policies to Flektor form and count nodes after
   collapsing mapping, condition, and formula activities into expressions and edge predicates.
2. Add a benchmark lane with the resulting node count, 10–100 KB outputs from a local fault
   server with realistic latency, and closed-loop load at 50, 100, and 200 evaluations per second.
   Report engine overhead (end-to-end time minus external call time) at p50, p95, and p99, plus peak
   RSS per process.
3. If the budget is missed, attribute and remove per-activation costs that still grow with workflow
   size after PERF-08 and PERF-09 (one view clone per commit, readiness and trace accounting over
   all nodes), and remeasure.

**Update 2026-11-30:** PERF-10 B39 misses the budget at every measured size (40–160 nodes, 10 KiB,
25/s, 4 vCPU): p99 engine overhead is 2.29–22.12 s and CPU per execution grows with slope
`k = 1.75`. A source review assigns the slope to per-activation work that grows with workflow size,
including whole-view serialization for retained-payload accounting and planner rebuilds with
timeline scans ([PERF-12](../RFC/RFC-PERF-12-large-workflow-commit-costs.md),
[PERF-13](../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md)). Configuration sweeps
showed that more worker concurrency lowers throughput at 120 nodes, and that the 100-KiB
`HOST_MEMORY_PRESSURE` failures come from the fixed 256-MiB retained-payload default
([PERF-15](../RFC/RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md)).
[PERF-16](../RFC/RFC-PERF-16-single-task-stateless-execution.md) measures a single-task stateless
path in case those changes leave a gap above two times. PERF-12 WP1 profiling then attributed 34%
of CPU at 120 nodes to building the redaction plan on every activation and event, the largest single
share, followed by view clones on load and planner rebuilds. Caching the compiled plan per
definition (PERF-12 WP7) cut CPU per execution by 43% at 120 nodes on the host, but the 4-vCPU
container cell gained only 10% throughput (2.734 successes/s) and p99 overhead stayed at 13.2 s. Profiling that cell showed most container CPU in glibc malloc; preloading
jemalloc cut CPU per execution by 62% and raised throughput by 34%, after which waits on shared state
bound latency (PERF-12 WP8–WP10). With `tikv-jemallocator` as the benchmark's global allocator, the
600-second cell reached 3.866 successes/s with 7.4-s p99 overhead. The remaining bound is the HTTP provider's fixed
10-ms spacing between requests to one origin (about 100 per second per Host), which every B39 call
shares and which a single-bureau production workflow would also hit; it is not configurable today.

### AD-02 — The prebuilt native runtime lacks required features

**Evidence:** The TypeScript SDK downloads the `runtime` profile of `flektor-app-loopback`
(`sdk/metadata/inventory/native-host-support.json`). That profile enables `graph-code`,
`plugin-host`, `postgres`, `secret-env`, and `secret-file` (`apps/loopback/Cargo.toml`). It does not
enable the SDK features `http`, `data-validation`, `decision-table`, `decimal`, or
`telemetry-otlp` (`sdk/rust/Cargo.toml`). HTTP, validation, and decision tables are published as
plugin sidecars ([HTTP connector](../features/18-05-http.md#first-party-release-package)); decimal
and OTLP have no sidecar form.

**Confidence:** verified.

**Impact:** With the prebuilt runtime, each HTTP call, validation, and table lookup crosses a
process boundary, which adds latency to AD-01, and decimal formulas are unavailable. A Rust host can
enable these features directly.

**Proposal:** Define a decision-service runtime profile (in-process `http`, `data-validation`,
`decision-table`, `decimal`, `telemetry-otlp`) and publish it as a selectable native runtime asset,
or document that this workload requires a Rust host. Record the size change in the
[distribution footprint review](distribution-footprint.md).

### AD-03 — No musl runtime target

**Evidence:** Native targets are `x86_64` and `aarch64` for `apple-darwin`, `unknown-linux-gnu`, and
`pc-windows-msvc` only. The existing service image is based on Alpine (musl). The TypeScript SDK
downloads its runtime on first create unless `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` points to a local
bundle (`sdk/typescript/README.md`).

**Confidence:** verified.

**Impact:** The service image must move to a glibc base, and the runtime asset must be baked into
the image so pods start without internet egress.

**Proposal:** Either add `*-unknown-linux-musl` targets, or document the glibc base-image and
offline-asset deployment as the supported container path, with a reference Dockerfile.

### AD-04 — Result reuse

**Evidence:** The Cache connector (`FLEKTOR.CACHE:OPERATION`) supports Redis standalone and Cluster,
gzip compression, bounded values up to 64 MiB, and TTLs per write
([Cache connector](../features/18-01-cache.md)). The expression library has `$pick` and `$sha256`
for a key over selected input fields, and date operators for a TTL computed from an expiry in the
output. The authoring schema also has a node `cache` policy (`key`, `ttlSeconds`, `condition`);
a search of `engine/application`, `engine/runtime`, and `hosting` found it only in validation, not
in a runtime consumer.

**Confidence:** verified for the Cache connector and operators; the node `cache` policy finding is
from a source search and needs confirmation by its owner.

**Impact:** No engine feature is needed. A workflow implements reuse as: `get` with a key derived
from the version and a hash of selected input fields; a hit edge to an `END` node that returns the
stored value with `origin: "reused"`; on a miss, the policy body, then `set` with the computed TTL,
then `END`. Two concurrent requests with the same key may both miss; this matches a plain cache-aside
pattern.

**Proposal:** Document the pattern in the Cache connector guide with a complete example. Confirm
whether the node `cache` policy is executed at run time; if it is not, record it as validated but
inactive in feature 07, or remove it before publication.

**Follow-up 2026-12-01:** the node `cache` policy has no runtime consumer. The composed pattern
also does not keep a retried execution from repeating external calls that already succeeded.
[LANG-01](../RFC/RFC-LANG-01-node-result-cache-policy.md) activates the policy for both needs.

### AD-05 — Service tokens

**Evidence:** The HTTP provider (`connectors/http/provider/src/provider/auth.rs`) requests OAuth2
`client_credentials` tokens with HTTP Basic client authentication and a form body that carries
`audience` and `scope`. It caches each token in process, keyed by token URL, grant, client,
audience, scope, organization, and an optional namespace, and reuses it across calls until it
expires. Token requests pass egress authorization and have a configurable timeout.

**Confidence:** verified for Flektor. The internal token service's protocol is not established: its
client library takes a non-standard `service_name` value, and its source was not available.

**Impact:** If the internal service follows OAuth2 client credentials, no Flektor change is needed.
If it needs client credentials in the body, extra form parameters, or a JSON body, the change is a
small extension of the HTTP provider's token request, not a new credential system.

**Proposal:** Check the internal service's token request against the provider. Open an HTTP
connector change only for the specific differences found; until then, an application host operator
can wrap the existing client library.

**Resolution 2026-12-03:** the internal token service is a plain HTTP call that returns a token in a
JSON body. [CONN-09](../RFC/RFC-CONN-09-http-token-exchange-authentication.md) adds static
JSON/form token requests, secret-handle resolution, expiry extraction, and a bounded per-process
cache. The workflow no longer needs to fetch or store the token in a node output.

### AD-06 — Decision log

**Evidence:** The terminal trace records per-node status, timings, attempts, error codes, and
traversed edges, and with `includeNodeOutputs` the redacted outputs of succeeded nodes. Inputs are
captured only for failed or retrying attempts (`attach_failed_attempt_inputs` in
`engine/runtime/src/engine/execution/node/run.rs`). Inputs and outputs share one budget
(`limits.trace_capture_bytes`, 256 KiB by default) and whole maps are omitted once it is spent. The
stateless execution audit carries the same trace
([observability](../features/22-observability-and-debugging.md#stateless-execution-audit)). The
`trace` fields in the authoring schema are untyped, and only `captureFailedAttemptInputs` is read.

**Confidence:** verified.

**Impact:** Credit decisions need an explainable record of what each step received and returned,
with personal data masked. With 100+ nodes and 10–100 KB payloads the budget is exceeded, and
succeeded inputs are never recorded.

**Proposal:** [AUD-01](../RFC/RFC-AUD-01-per-node-trace-capture.md) adds a typed per-node capture
policy (fields and masks for input and output) applied when the value is captured, delivered
through the existing trace and audit record. No new sink is needed.

### AD-07 — Validation coercion and formats

**Evidence:** The Flektor JSON Schema profile v2 accepts `format` values `date-time` and `uri` only
and does not coerce types ([workflow guide](../features/07-workflow-definition-and-composition.md#perfil-de-json-schema-de-flektor)).
The existing engine validates with coercion enabled.

**Confidence:** verified.

**Impact:** Schemas that rely on coercion or on `email`, `uuid`, or `date` formats must change.

**Proposal:** Keep validation strict; convert values explicitly in the node input.
[CONN-05](../RFC/RFC-CONN-05-validation-profile-formats.md) adds `date`, `uuid`, `email`, `ipv4`,
and `ipv6` and documents the conversion pattern.

### AD-08 — Decimal arithmetic

**Evidence:** `$math` evaluates in binary64. `$decimal` provides exact base-10 arithmetic with
34–38 digits and nine rounding modes behind the opt-in `decimal` feature
([values and expressions](../features/03-values-types-and-serialization.md#modelo-y-api-de-rust)).

**Confidence:** verified for availability; the existing formulas have not been checked against the
`$decimal` function set.

**Impact:** Credit formulas need exact decimal results with an explicit scale. `$math` is not
suitable for them.

**Proposal:** Enable `decimal` in the decision-service profile (AD-02). Check the functions the
existing formulas use against the `$decimal` Tier 1 and Tier 2 sets, and compare results on a
sample of real inputs, including rounding at the scale boundary.

### AD-09 — Version protection

**Evidence:** The existing per-version state machine depends on counters and thresholds kept by the
application. Flektor results expose the terminal status and stable error codes.

**Confidence:** verified.

**Impact:** The behavior stays outside the engine, as the service owner decided.

**Proposal:** The application checks version state before calling `run` and refuses disabled
versions without starting an execution. After the result, it records success or failure using the
terminal status and error class instead of only the response status code. Protection of individual
bureaus and models uses node `circuitBreaker` policies (AD-10), so one failing dependency can
trigger a fallback path instead of disabling the whole version.

### AD-10 — Circuit-breaker state storage

**Evidence:** The `circuitBreaker` policy has `group`, `threshold`, and `openForMs`. Its store is
in-memory per process, or Redis through the control provider, whose deterministic admission
requires a PostgreSQL decision store (`infrastructure/control/redis/README.md`).

**Confidence:** verified.

**Impact:** Per-process state is acceptable for dependency protection in a stateless service: each
pod opens its own node breaker. It does not meet the adopter's version-level requirement for one
state shared across pods.

**Proposal:** Keep node-level breaker semantics and storage unchanged. Implement a separate
workflow-level breaker backed by a stateless Redis store that supports standalone Redis and Redis
Cluster without PostgreSQL.

**Follow-up 2026-12-13:** [LANG-03](../RFC/RFC-LANG-03-workflow-circuit-breaker.md) implements
the workflow policy, journaled admission and replay, Redis standalone/Cluster store, and Host
controls. Manual controls require a configured runtime event sink so each mutation records the
supplied principal. The earlier proposal against shared state applied only to the node-level store.

### AD-11 — APM integration

**Evidence:** OTLP export of traces, metrics, and logs is behind `telemetry-otlp`
([observability](../features/22-observability-and-debugging.md#optional-telemetry-exporters));
outbound HTTP propagates W3C trace context by default. The TypeScript SDK accepts application
`LogSink`, `MetricsSink`, and `RuntimeEventSink` adapters.

**Confidence:** verified for Flektor; agent and header configuration of the existing APM is not
checked.

**Impact:** Execution traces must join the service's existing request traces.

**Proposal:** Export OTLP to the cluster's APM agent and send logs through the service's existing
logger via `LogSink`. The HTTP provider sends W3C `traceparent` and `tracestate`; confirm that the
APM tracer version in use extracts W3C context. The missing piece is the OTLP exporter in the
TypeScript runtime and its Host options, covered by
[SDK-05](../RFC/RFC-SDK-05-service-runtime-profile.md) WP4.

### AD-12 — Lookup tables

**Evidence:** Decision tables combine conditions within a rule with AND, support `eq`, `ne`,
comparisons, `in`, `between`, and `exists`, and offer `first`, `unique`, and `collect` hit policies
([decision table](../features/18-04-decision-table.md)). Tables are assets pinned by digest.

**Confidence:** verified.

**Impact:** OR and NOT across conditions become several rules or `ne`. A cell accepts one operator,
so a half-open range such as `18 <= age < 25` cannot be written. The existing engine's `in` tests
whether a list-valued column contains the input, and Flektor has no array column type. Tables become
versioned assets instead of request data.

**Proposal:** Register each table as an asset with the policy version. Use `$find` over a constant
only for small tables that do not need separate review.
[CONN-06](../RFC/RFC-CONN-06-decision-table-conditions.md) adds multi-operator cells, negation,
rule alternatives, and array columns.

## Integration options

| Criterion | Embedded TypeScript SDK (`process` mode) | Separate Flektor Host | Rust service |
| --- | --- | --- | --- |
| Request path | Service → loopback Host → providers; application operators cross PortBridge | Service → network → Host → providers | One process |
| Added hops per evaluation | Loopback start and result; one PortBridge round trip per application operator | Network start and result; remote ports for application operators | None |
| Feature availability today | Prebuilt `runtime` profile only (AD-02) | Any build the team deploys | Any SDK feature |
| Fault containment | Host fault ends the child, not the API process | Host fault isolated from the API | A native fault ends the service |
| Scaling | API and engine scale together per pod | Two deployments scaled separately | One deployment |
| Operations | One deployment, larger pods | Two deployments, authenticated non-loopback listeners | One deployment, new language |
| Reuse of existing code | Keeps the API, policy repository, and version-state code | Same as embedded | Rewrites them |
| Main risk | AD-01 plus PortBridge overhead for operators | AD-01 plus network latency and Host operations | Team skills and rewrite scope |

The embedded option has the smallest change and keeps application code, but depends on AD-02 being
solved. The Rust service has the fewest hops and full feature access, which matters most for AD-01.
A separate Host adds a network hop and an operated service without a benefit at this scale. The
first benchmark (AD-01) should run the same policies through the embedded and Rust paths so the
choice rests on measured overhead.

## Adoption plan

| Phase | Work | Exit criteria |
| --- | --- | --- |
| 0. Evidence | Convert the largest policies, count nodes, PERF-10 and PERF-11, measure embedded and Rust paths | Engine overhead p99 under 200 ms at the target peak with the largest policy, or a ranked list of what blocks it |
| 1. Runtime | SDK-05, AUTH-05, PERF-12, PERF-13, PERF-15, PERF-16 if gated open, and the formula check for AD-08 | `service` runtime asset published for glibc; decimal results match reference values |
| 2. Capabilities | AUD-01, CONN-05, CONN-06, CONN-09, and the AD-04 pattern | Contract review under feature 24; feature guides updated |
| 3. Integration | Policy registration from the existing repository, version-state guard (AD-09), APM wiring (AD-11) | The service's API contract tests pass unchanged |
| 4. Shadow | Run both engines on live traffic and compare decisions | Agreed decision-equivalence rate over an agreed period; differences explained by deliberate semantic changes |
| 5. Cutover | Per-version flag with rollback to the existing engine | — |

Equivalence in phase 4 is measured on business outcomes (decision, amounts, reason codes), not on
intermediate shapes, because the Flektor forms deliberately differ.

## Not established

- How many of the 100+ activities remain nodes after conversion to Flektor form.
- Engine overhead for any workflow above 40 nodes under concurrent load, or with 10–100 KB outputs.
- PortBridge round-trip cost per application operator under load.
- Whether every formula maps to the `$decimal` function set (AD-08).
- Whether internal services accept W3C trace context (AD-11).
- Peak memory per pod for the target workload.
