# SDK developer experience review

Reviewed against `25c65d03` on 2026-11-16. This review walks the first-hour path of a new user:
install, create a session, register and run a workflow, provoke a failure and read the error, and
write a test. Priorities are reviewer estimates.

## Scope and method

The request for this review named six SDKs: Rust, TypeScript, Python, Go, Kotlin, and Java. The
repository contains two. `sdk/README.md` states that "Flektor 1.0 publishes two SDKs and a separate
Plugin SDK", and the session inventory lists only `rust` and `typescript` rows. The review covers
those two and records the absence of the other four as DX-01.

- **Read:** the [Rust](../getting-started/rust.md) and [TypeScript](../getting-started/typescript.md)
  quickstarts, `examples/quickstart/`, the Rust SDK guide (`sdk/rust/src/README.md`), the
  [TypeScript SDK guide](../../sdk/typescript/README.md), the
  [write and test guide](../guides/write-and-test-a-workflow.md), the session inventory and
  conformance inputs under `sdk/metadata/`, the
  [error catalog](../../contracts/1.0.0/errors.json), the
  [SDK capability matrix](../../contracts/1.0.0/sdk-capability-matrix.json), and the public session
  and error types of both SDKs.
- **Executed:** two read-only scripts over `errors.json` and `session-inventory.json` to count
  catalog entries and compare method names. No example was compiled or run: the Rust example needs
  a full workspace build and `protoc`, and the TypeScript example needs a native runtime archive
  from a release that this checkout cannot confirm exists.
- **Web research:** none.

Build latency is covered by the
[compilation and validation latency review](compilation-and-validation-latency.md) and package size
by the [distribution footprint review](distribution-footprint.md).

## The path, side by side

| Step | Rust | TypeScript |
| --- | --- | --- |
| Install | `flektor-sdk = { version = "=1.0.0", default-features = false, features = ["protocol", "yaml"] }`, plus `protoc` ≥ 3.15 on `PATH` | `npm install @flektor-io/sdk`; first `Flektor.create()` downloads a native runtime over HTTPS |
| Parse a document | `Document::parse(bytes)` returning `Result<_, Report>` | `Workflow.fromYAML(text)`, `Workflow.fromJSON(doc)`, `Workflow.parse(value)` |
| Create a session | `Flektor::create(scope).await?` | `await Flektor.create({ scope })` |
| Register and run | `app.register(document)`, `app.run(&registration, json!(..))` | `app.register(workflow)`, `app.run(registration, {..})` |
| Read a failure | `ExecutionResult { status: String, error: Option<FlektorError>, .. }`; call errors are `Err(FlektorError)` | `ExecutionResult { status: string, error?: FlektorError, .. }`; call errors throw `FlektorError` |
| Write a test | opt-in `testing` feature: deterministic clock, testkit, handlers, traces | `@flektor-io/sdk/testing`: `SimulationRuntime`, `FakeClock`, in-memory stores, `runGraph` |
| Close | `app.close().await?` | `await app.close()` |

The session shape is the same in both languages, and both treat a failed workflow as an outcome
rather than a thrown error (consumer test `session.failed-workflow-is-outcome`). That consistency is
the strongest part of the experience.

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| DX-01 | P1 | Four of the six SDK languages named in product planning do not exist in the repository. | Messaging decision |
| DX-02 | P1 | The Rust quickstart requires installing `protoc` and overriding default features before "hello world". | No |
| DX-03 | P1 | The catalog's `recommendedAction` is not carried on the TypeScript error object, and seven failure causes of the first `create` collapse into one code. | No |
| DX-04 | P2 | Authoring entry points and result fields differ between languages without an idiomatic reason. | Before the API freezes |
| DX-05 | P2 | The test guide has no test, and the two testing surfaces share no names. | No |
| DX-06 | P2 | The TypeScript quickstart asks for Node.js and Bun; the SDK guide says either. | No |
| DX-07 | P3 | Capability differences are recorded in JSON matrices that a user reads only after hitting them. | No |

### DX-01 — Two SDKs, not six

**Evidence:** `sdk/README.md`; `sdk/` contains `rust/`, `typescript/`, and `metadata/`;
[versioning policy](../reference/versioning-policy.md) ("only the supported Rust and TypeScript
SDKs"). A tracked-file search for Python, Go, Kotlin, or Java SDK directories found none; the
`connectors/python` package is an operator, not an SDK.

**Confidence:** verified.

**Impact:** Anyone who reads Flektor described as a six-language engine. Python, Go, and JVM users
have no supported client today.

**Proposal:** Align external descriptions with the repository before 1.0. If more languages are
planned, start from a remote-only client over the Connect JSON protocol, which needs no native
bridge. Effort S for wording, L per language. New public API under feature 24.

### DX-02 — Rust install has two avoidable hurdles

**Evidence:** The [Rust quickstart](../getting-started/rust.md) requires `protoc` and
`default-features = false, features = ["protocol", "yaml"]`. `sdk/rust/build.rs` fails the build
with a message when `protoc` is missing. `sdk/rust/Cargo.toml` sets `default = ["graph"]`, and
`graph` already implies `protocol` and `yaml` together with `host`, `egress`, `plugin-manager`, and
others. The quickstart also pins `=1.0.0`, which blocks patch updates.

**Confidence:** verified for the manifest and build script; the build was not executed.

**Impact:** Every Rust newcomer. A system tool outside Cargo is the most common first-build failure
in Rust crates that compile protobufs, and the feature override contradicts the documented default.

**Proposal:** Check in or package the generated protobuf code so consumers do not need `protoc`,
and make the quickstart use either the default features or a named `quickstart` feature. Effort M.
Feature names and defaults are public (feature 24); packaging generated code is not.

### DX-03 — Errors are classified well but not actionable in the SDK

**Evidence:** [errors.json](../../contracts/1.0.0/errors.json) has 312 entries (176 `engine`, 136
`sdk`), each with `category`, `retryable`, `terminal`, `pausable`, `description`, and
`recommendedAction`; 13 declare a `detailsSchema`. The 312 actions reduce to 284 distinct texts
after removing the code name, so they are mostly specific. `FlektorError` in
[sdk/typescript/packages/core/src/errors.ts](../../sdk/typescript/packages/core/src/errors.ts)
exposes scope, code, category, the three flags, details, phase, node, correlation ID, origin, and
delivery state, and has no description or action field. No TypeScript source references
`recommendedAction`; in Rust it is read in `engine/domain/src/error/code.rs` and used by the CLI
(`apps/cli/src/host_error.rs`). Separately, the TypeScript guide states that network, timeout,
archive, identity, and cache-publication failures of the first runtime download all surface as
`NATIVE_BRIDGE_LIBRARY_MISSING`.

**Confidence:** verified by reading and by a text search; whether the Rust SDK error exposes the
action through a method was not confirmed.

**Impact:** A TypeScript user who catches an error sees a code and a message and must open the
catalog JSON to learn what to do. A user behind a proxy cannot tell a blocked download from a
corrupt archive.

**Proposal:** Add `description` and `recommendedAction` accessors that look up the generated
catalog, and add a stable `details.reason` to the runtime-download failure. Effort S. Additive API;
the texts stay outside the stability contract as the Rust guide already states.

### DX-04 — Names and shapes that differ without a language reason

**Evidence:** Rust parses with `Document::parse(&[u8])`
(`sdk/rust/src/authoring/workflow.rs`); TypeScript has `Workflow.parse`, `fromYAML`, `fromJSON`, and
`create` (`sdk/typescript/packages/sdk/src/authoring.ts`). The Rust parse error is a `Report` that
the quickstart converts with `format!("{report:?}")` because it is not used as a standard error.
Rust `ExecutionResult` carries `request_id`, `idempotency_key`, and `trace` and no workflow
identity; TypeScript `ExecutionResult` carries `workflowId`, `workflowVersion`, `revision`,
`definition`, and `runtimeProfile` and no request ID. `status` is an untyped string in both.

**Confidence:** verified.

**Impact:** Teams that use both SDKs, and documentation that must explain each language separately.

**Proposal:** Before the API baseline freezes, give both SDKs the same noun for a parsed document,
the same result fields, and a closed status type. Effort M. Public API in both languages
(feature 24); breaking after publication.

### DX-05 — "Write a test" has no worked example

**Evidence:** [The guide](../guides/write-and-test-a-workflow.md) is 33 lines with a checklist and
no code. The TypeScript testing module exports `SimulationRuntime`, `FakeClock`, and `runGraph`
(`sdk/typescript/packages/sdk/src/testing.ts`); the Rust guide describes "deterministic clock,
testkit options, handlers, and traces" behind the `testing` feature. The TypeScript guide calls
simulation helpers "non-normative test tools".

**Confidence:** verified.

**Impact:** Every user at the fourth step of the path. Details are in the
[user testing toolkit review](user-testing-toolkit.md).

**Proposal:** Add one tested example per language to the quickstart projects. Effort S.

### DX-06 — Conflicting runtime requirement

**Evidence:** The TypeScript quickstart says "Install Node.js 22.13 or newer and Bun 1.4 or newer";
the SDK guide says "requires Node.js 22.13+ or Bun 1.4+".

**Confidence:** verified.

**Impact:** Small; a Node-only user installs a second runtime.

**Proposal:** Correct the quickstart. Effort S.

### DX-07 — Differences discovered late

**Evidence:** The capability matrix marks `host-admission-drain` as Rust-only and planned for
TypeScript, `embedded-local-runtime` as Rust-only, and `sdk-managed-loopback-host` as
TypeScript-only. The session inventory `parity` section marks Code `continue-as-new` as unavailable
in Rust Code. The Rust quickstart notes that the base managed Host is stateless and that PostgreSQL
needs the `postgres` feature.

**Confidence:** verified.

**Impact:** Users who prototype in one SDK and deploy with the other.

**Proposal:** Generate a short "differences between SDKs" page from the matrix, next to the
generated [feature status](../reference/status.md). Effort S.

## Surprising defaults

- A managed Host is stateless by default in both SDKs; a crash loses running executions (feature
  09). This is documented, and it is the opposite of what "durable workflow engine" suggests.
- The first TypeScript `Flektor.create()` performs a network download with a 60-second deadline.
- The Rust default feature set is large (`graph` enables Host, protocol, egress, and the plugin
  manager); see the distribution footprint review.

## Not established

- Whether either quickstart builds and prints the expected output on a clean machine.
- Whether `flektor-sdk` and `@flektor-io/sdk` are published; `RELEASE.md` describes a first
  publication that may not have happened.
- Whether the session inventory's TypeScript rows, which name a `Worker` owner with methods such as
  `publishEvent`, describe the current public surface or an older one. `session.ts` exposes
  `workflows`, `executions`, and `events` families like Rust.
- Message quality of individual runtime errors; only the catalog text was read.
- Open product question: are Python, Go, Kotlin, and Java SDKs a commitment or an aspiration?

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Align language claims with the two shipped SDKs | DX-01 | S | None | Messaging yes | No |
| P1 | Remove `protoc` and the feature override from the Rust first build | DX-02 | M | Feature set if renamed | No | No |
| P1 | Expose catalog description and action on SDK errors; split the download failure | DX-03 | S | Additive API | No | No |
| P2 | Unify document, result, and status shapes across SDKs | DX-04 | M | Public API, both SDKs | Decide before freeze | Yes |
| P2 | Tested test examples per language | DX-05 | S | None | No | No |
| P2 | Fix the Node.js and Bun requirement | DX-06 | S | None | No | No |
| P3 | Generated SDK differences page | DX-07 | S | None | No | No |
