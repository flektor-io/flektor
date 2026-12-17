# RFC CONN-10: JavaScript source as a workflow operator

**Status:** Proposed 2026-12-03. No implementation, sandbox qualification, or performance
measurements exist. Initial prototypes are experimental and cannot run untrusted production code.

**Priority:** **P4 (lowest)**. The owner deferred this RFC on 2026-12-04 until all other RFC work is complete; the security and compatibility gates below still apply.

**Owners:** new neutral `connectors/javascript` contract and its optional provider; plugin API and
connector catalog owners; Host composition and external-execution reservation owners; TypeScript
SDK and SDK-10 kernel integration owners; security and performance owners. Architecture, SDK,
security, and connector owners review the proposal.

**Code baseline:** `93ace1c12303ee71d8263af6b565ba2b4c2b3e36` (2026-12-03). Recheck source and
working-tree changes before implementation.

**Dependencies:** [SDK-10](RFC-SDK-10-flektor-kernel.md) for the kernel and its shared Host
operator integration; [PERF-17](RFC-PERF-17-flektor-kernel-performance.md) for independent kernel
measurements; [SEC-00](RFC-SEC-00-security-verification-harness.md) for hostile-guest evidence;
[DUR-01](RFC-DUR-01-connector-effect-safety.md) and [EVO-00](RFC-EVO-00-execution-pins-and-engine-upgrades.md)
for effect and identity; [PLUG-00](RFC-PLUG-00-wasm-component-operators.md) for the separate,
currently unsupported Wasm component model; [feature 24](../features/24-versioning-compatibility-and-contracts.md).

## Intent and trust boundary

Allow a Flektor workflow definition to carry a JavaScript function body as JSON text, evaluated as
an optional operation over JSON input. The same workflow contract is usable by Flektor Host and by a
TypeScript application embedding Flektor Kernel. The application or Host installs a provider; the
kernel base does not contain a JavaScript engine, network client, secret store, or sandbox.

**Trust decision:** external customers can author the JavaScript. Treat source, inputs, outputs,
errors, and any derived artifact as untrusted. Approval to register a workflow is not proof that its
code is safe. No implementation can be marketed or enabled for untrusted production use until its
specific supported environment passes the qualification gates in this RFC. Missing isolation fails
closed; there is no automatic fallback to native `eval`, `Function`, or `node:vm`.

This proposal changes SDK-10's normative exclusion of source code in definitions and its `no eval`
purpose. On acceptance, update that RFC deliberately with a separately versioned opt-in profile;
its existing kernel profile and default remain unchanged. This document does not assert that change
has already occurred.

## Existing evidence

- [Python/Wasm](../features/18-07-python.md) exposes `FLEKTOR.PYTHON:RUN` with a Host-registered
  `functionId`, not Python source embedded in the workflow. Its configured provider checks a scoped
  module digest and uses core Wasm with a JSON ABI, rejects all imports, enforces resource limits,
  and creates a fresh instance per invocation. The connector supports capability forwarding as well.
- [`connectors/python/src/definition.rs`](../../connectors/python/src/definition.rs) owns a neutral
  descriptor and capability; [`provider.rs`](../../connectors/python/provider/src/provider.rs) owns
  provider dispatch and Host reservation. Reuse these architectural seams, not the Python identity
  or an assumption that JavaScript artifacts implement its ABI.
- The TypeScript Host exposes `defineHostOperator`, while SDK-10 proposes sharing its contract with
  Kernel under a separate proof gate. A first-party connector/provider and an application-owned Host
  operator are distinct mechanisms; do not pretend they are already interchangeable.
- The Python provider uses Wasmtime core modules. PLUG-00's Wasm components and WIT are not a
  supported product contract. [ComponentizeJS](https://github.com/bytecodealliance/ComponentizeJS)
  produces components and describes itself as experimental; it is not a drop-in producer for Python's
  ABI. Its toolchain and dependency cost require separate assessment.
- [QuickJS](https://bellard.org/quickjs/quickjs.html) exposes memory and interrupt controls, but
  these alone do not establish a hostile-code security boundary. [Node's `node:vm` documentation](https://nodejs.org/api/vm.html)
  explicitly says it is not a security mechanism. Web Workers can be terminated, but a worker alone
  is not an authorization or resource-isolation boundary.

## Alternatives and decision

| Alternative | Source in workflow JSON | Strengths | Costs and disposition |
| --- | --- | --- | --- |
| Registered compiled function like Python | No: use `functionId` | Existing artifact pin and Wasm model | Does not meet the inline-source requirement; defer as a separate mode |
| Inline source, provider-selected engine | Yes | Reuses operator/capability boundary; light base kernel | **Prototype first**, with one versioned execution contract and qualified provider |
| Inline source compiled to Wasm at registration | Yes | Artifact digest and isolated execution can mirror Python | Candidate after a bounded compilation and provenance proof; not assumed compatible with Python ABI |
| JavaScript engine embedded in base kernel | Yes | Potentially one local implementation | Rejected for the initial release: adds engine and security obligations to every consumer |
| Host JS `eval`/`node:vm` or Worker alone | Yes | Low apparent integration cost | Rejected as an untrusted-code security boundary |
| Custom JavaScript-like subset | Yes | Smaller language may permit stronger bounds | Deferred: would be a separate language and compatibility burden |

**Decision:** define one Flektor operation and provider-neutral JSON contract. Prototype inline
source with a separately deployed or embedded **optional, qualified** provider. Select the engine
and isolation mechanism only after WP2 evidence. A TypeScript process may integrate the provider,
but TypeScript itself is not the sandbox. Rust Host, TypeScript Kernel, and browser support are
independent qualification targets, not implied by one another. If no candidate meets the security,
size, and portability gates, defer the feature rather than lower the trust boundary.

## Candidate engines and Wasm toolchains

No engine has been selected or qualified. Compare the candidates below under the same language
profile, input corpus, trust model, isolation boundary, and resource budgets. The engine and the
isolation mechanism are distinct decisions; being small, written in Rust, or running inside a Worker
does not establish a security boundary for untrusted customers.

| Candidate | Why evaluate it | Questions that must be measured or answered |
| --- | --- | --- |
| [QuickJS](https://bellard.org/quickjs/quickjs.html) | Embeddable engine with memory, stack, and interrupt controls | Native and Wasm embedding, effective isolation and cancellation, build size, dependency and maintenance cost |
| [QuickJS-NG](https://github.com/quickjs-ng/quickjs) | Independently maintained QuickJS variant | Profile compatibility, version policy, security updates, limits, and actual differences against QuickJS |
| [Boa](https://github.com/boa-dev/boa) | Rust JavaScript engine with a Wasm demonstration and runtime limits | The project describes itself as experimental; verify conformance, aggregate memory controls, interruption, binary size, and performance in the selected embedding |
| [V8](https://github.com/v8/v8) | Established JavaScript engine, potentially useful in a Host provider | Distribution and integration costs, deployment boundary, and resource controls; Node's `node:vm` is not a security boundary |

Evaluate [Javy](https://github.com/bytecodealliance/javy) separately as a **JavaScript-to-Wasm
toolchain**, not as an independent JavaScript engine. Record its engine version, artifact and
runtime sizes, actual imports, ABI, dynamic-linking requirements, and source-to-artifact provenance.
Do not assume Javy's output works with Python's import-free core Wasm ABI. Evaluate ComponentizeJS
separately as a component-producing toolchain; neither approach changes PLUG-00's unsupported status
or bypasses provider qualification. QuickJS bytecode is engine-version-specific and must not be
accepted from an untrusted source as a trusted executable artifact.

### Candidate comparison protocol

- Prototype QuickJS, QuickJS-NG, and Boa with a pinned version and the same provider contract.
  Evaluate V8 as a Host-side option, and a Wasm toolchain separately. A candidate unavailable on a
  target or blocked by dependency policy is recorded as blocked with its reason, not silently omitted.
- Run identical fixtures for JSON transforms, branches, arrays, representative arithmetic,
  malformed scripts, invalid output, Unicode, and numeric boundaries. Validate expected results
  before timing and compare stable error classifications; report any language-profile mismatch.
- Run the WP2 hostile-guest corpus against the complete embedding and its actual isolation boundary,
  including infinite loops, memory/stack exhaustion, capability escape, cancellation, and tenant
  separation. Engine-level limits are measured controls, not proof of containment. A candidate that
  cannot satisfy the target's security gate is ineligible for that target regardless of speed.
- Measure cold compilation and startup, warm execution, dispatch and JSON-boundary overhead,
  allocation/retained memory, CPU where available, full artifact size, and dependency closure.
  Use matched environments and the PERF-00/PERF-17 measurement convention. Record engine and
  compiler versions, features, workload digests, warmup, sample count, and variability; make no
  relative-speed or size claim without comparable evidence. Do not infer that Boa is faster or
  smaller because it is written in Rust, or infer that a Wasm runtime makes JavaScript deterministic.
- Report compatibility with workspace MSRV, licenses, architecture and unsafe-code rules, update
  cadence, deployment support, and platform-specific costs. Make the provider selection only after
  independent security and compatibility review; prefer the simplest candidate meeting the gates.
  When evidence is insufficient, leave selection pending and fail closed rather than choosing by
  popularity or generic upstream benchmarks.

## Proposed contract

The example is illustrative, not an existing schema or API:

```json
{
  "id": "calculate",
  "operation": "FLEKTOR.JAVASCRIPT:RUN",
  "input": {
    "source": "return { total: input.amount * (input.vip ? 0.9 : 1) };",
    "input": { "amount": 1000, "vip": true }
  }
}
```

- The author supplies one function **body**, evaluated with a single JSON `input`; its return value
  must be a JSON object. Define strict mode, syntax version, parser and accepted built-ins in a
  versioned language profile after prototype qualification. Syntax is checked during registration;
  incompatible profile or provider fails before execution. No implicit `async`, module imports,
  dynamic imports, `eval`, `Function`, timers, network, filesystem, process, environment, secrets,
  clock, or random APIs are available. Test effective capabilities rather than relying on names
  removed from a global object.
- Reject missing source, non-JSON/unsupported values, cycles, non-finite numbers, oversized input or
  output, and non-object output with stable, redacted diagnostic codes. Specify safe integer,
  negative-zero, and JSON conversion rules compatible with feature 24. JavaScript binary floating
  point is not exact decimal arithmetic; financial workflows must use explicitly defined decimal
  values/operations. Do not promise cross-engine bitwise equivalence until the pinned profile and
  conformance vectors establish it.
- External I/O is a separate workflow operation. A script cannot invoke Host operators, the kernel,
  or host callbacks. Input/output schemas are validated through the existing JSON Schema profile.
  Cancellation and timeouts terminate or fence the isolated work; they cannot guarantee that a
  compromised provider performed no side effects. No provider gets ambient capabilities.
- Policy is opt-in and off by default. The Host or application decides who can register definitions,
  which profile/provider is enabled, and per-tenant concurrency and resource ceilings. The workflow
  cannot raise or disable limits. Missing or unqualified providers produce a stable unsupported or
  unavailable error and never fall back to in-process native execution.
- A future shared Host operator adapter may dispatch the same operation from TypeScript Kernel if
  SDK-10's conformance and independent-package gates pass. Do not require an import of the complete
  TypeScript SDK, or introduce a second JS-specific handler contract. The low-level Kernel step API
  can return the operation to an application-provided qualified adapter. No WASI, Wasmtime, or
  JavaScript runtime is introduced into the base kernel by this proposal.

## Identity, lifecycle, and data

A definition containing source is executable configuration. The existing canonical workflow hash
must include the exact source and language profile. Inventory the current serialization and identity
paths before selecting any new fields or digests; do not invent a parallel hash silently. The
execution pin must bind the provider/engine build and profile (and compiled artifact digest when
used), so a restart or upgrade cannot silently change semantics. Define the migration and retention
policy through EVO-00 and feature 24 before any public release. If source is compiled, only artifacts
created from that source by the approved compiler/configuration are admissible; verify the binding
and digest, and never accept arbitrary user-supplied executable bytecode as trusted cache.

Use a fresh isolated invocation state. A bounded cache may store compiled programs keyed by source,
profile, engine and compiler versions, configuration, and tenant isolation; cache hits must not share
mutable globals or cross-tenant data. Enforce per-invocation and aggregate concurrency, cache, code,
input, output, CPU/time, stack, and memory limits. Bound compilation separately and include cache
invalidation, resource exhaustion, cancellation and worker cleanup tests.

Source text is part of the workflow definition and can be stored or exported with it. It is not a
secret-storage facility: authors must not embed credentials. Avoid logging source, input, output, or
exception text by default; return stable error codes, safe paths, and bounded diagnostics. Respect
existing authorization and redaction for workflow reads, exports, traces, and replay. A digest does
not conceal low-entropy source. Inputs/outputs used by durable workflows follow existing retention and
redaction rules; do not claim exactly-once effects or introduce a new replay protocol here.

## Work packages and promotion gates

### WP0. Threat model and execution profile

Document trust boundaries, attacker controls, tenant isolation, registration authorization, resource
ceilings, side effects, host imports, process/worker lifecycle, version identity, and platform
limitations. Define the versioned syntax, JSON conversion and diagnostics with contract and security
owners. Specify safe publication, rollback, restart and replay behavior; unsupported environments
stay disabled. Threat-model compilation as well as execution.

### WP1. Neutral contract and authoring

Define a new connector capability, descriptor, validation and error mapping in the owning connector
and neutral plugin API seams. Define source in the existing operation input/config model, with
versioned profile and shared fixtures. Check source is static for a compiled definition and not
resolved from untrusted event input as executable code; never log source on parse errors. Integrate
with the existing operation catalog, authoring validation, redaction and generated contracts using
source-to-output tooling. Update SDK-10's exclusion only as part of an approved contract change.
Do not alter Python's operator, ABI, or generated artifacts by hand.

### WP2. Provider prototype and security qualification

Build disposable reference prototypes for the candidate engines and Wasm toolchain in the
comparison protocol above. Record exact engine versions, licenses, dependencies,
CPU, memory, artifact size, cold/warm invocation cost, import configuration, and process boundary.
Prove the embedding and provider enforce limits against hostile input. Engine memory/interrupt APIs
alone do not prove containment. Reuse Python provider utilities only after extracting genuinely
language-neutral ownership without changing Python behavior; do not introduce connector-to-connector
dependencies. Evaluate Rust native, Node and browser separately. A browser Worker alone is not a
sandbox; if enforceable isolation cannot be demonstrated, that target remains unsupported.

Gate each target on SEC-00 hostile-code tests: infinite loops, recursion, allocation and compilation
bombs, forbidden globals/imports, prototype escapes, attempts to access files/network/clock/random,
tenant and instance leakage, late results, cancellation, crashes, concurrent exhaustion, source and
secret redaction, and recovery. Verify actual OS/Wasm boundaries and aggregate limits. An unavailable
security primitive or missing evidence blocks that target; it does not silently weaken the profile.

### WP3. Host and Kernel adapters

Integrate the qualified provider into Host through the existing neutral capability and external
reservation/fencing path. Kernel dispatches the same capability via the SDK-10 application operation
boundary; provide an optional TypeScript adapter independent of the full SDK when the shared
operator proof succeeds. Do not make a kernel executable synchronously invoke an async provider.
Check disabled, missing, cancelled and failed provider behavior. Keep the no-JavaScript build, npm
package and kernel-only tests independent, and use PERF-17 to quantify opt-in overhead.

### WP4. Portability, replay, and conformance

Run the same scripts through qualified Host and Kernel providers using matching profile, engine
identity, limits, input and stimuli. Compare JSON results and stable errors; separately test limit
and timeout outcomes, which may depend on scheduling. Include syntax, arrays, branch logic,
Unicode, safe-number boundaries, floating-point and `-0`, exceptions, invalid results and malicious
programs. Runtime/engine changes require compatibility and migration evidence. A second engine or
compiled backend is supported only after this corpus passes; do not infer parity from both accepting
JavaScript. For durable Host replay and recovery, prove source/provider pins, journal behavior,
redelivery and fencing through existing fixtures; deterministic results alone do not establish
exactly-once execution.

### WP5. Measurement, documentation, and release

Measure cold compile/initialization, warm invocation, throughput, allocation/retained memory,
JavaScript/Wasm conversion, artifact size and kernel-only build graph under PERF-00/PERF-17. Keep
untrusted prototypes opt-in and unreleased until evidence is reviewed. Document provider selection,
workflow author permissions, security boundaries, language profile, decimal limitations, platform
support, migration, and no-secret-in-source guidance. Update feature 07, feature 18 connector
inventory and fiche, feature 23, feature 24, SDK docs and generated artifacts when implementing.
No latency or footprint improvement is promised without measured evidence.

## Validation

- Connector and provider unit tests; schema, generated catalog, stable errors and input/output
  fixtures; source identity and version-change tests.
- Same-definition Host/Kernel conformance where both targets are qualified, plus SDK-10 tests and
  existing Python connector regression tests. Record nonzero test counts and separately test a build
  without the optional provider.
- SEC-00 security and resource-exhaustion tests per target; durable Host fencing and recovery tests;
  tests for no ambient imports and tenant isolation.
- `./scripts/check.sh fast <owner>` and focused tests during implementation;
  `./scripts/check.sh affected --docs <owners>`, `contracts`, `generated`, `api`, `dependencies`,
  `msrv`, full `./scripts/check.sh`, `docs`, and `git diff --check` as applicable to final changes.
- If a platform, sandbox, compiler, or kernel prototype is unavailable, record the gate as pending;
  do not classify it as passing or release the target.

## Rollback

Before publication remove the opt-in capability and provider. After publication, disable an unsafe
provider fail-closed and follow feature 24 versioning and migration policy; existing definitions
cannot silently execute with a different engine. Retain historical identity and recovery evidence.

## References

- [Python connector](../features/18-07-python.md), [plugin architecture](../features/17-plugins.md),
  [SDK-10](RFC-SDK-10-flektor-kernel.md), [PERF-17](RFC-PERF-17-flektor-kernel-performance.md).
- [QuickJS embedding and resource controls](https://bellard.org/quickjs/quickjs.html),
  [QuickJS-NG](https://github.com/quickjs-ng/quickjs), [Boa](https://github.com/boa-dev/boa),
  [Javy](https://github.com/bytecodealliance/javy), [Node VM security boundary](https://nodejs.org/api/vm.html),
  [ComponentizeJS](https://github.com/bytecodealliance/ComponentizeJS).
