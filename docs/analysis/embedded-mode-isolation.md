# Embedded mode isolation review

Reviewed against `25c65d03` on 2026-11-16. [Feature 28](../features/28-limitations-and-absent-capabilities.md)
states that managed local creation shares the consumer process with the Host and the native bridge
and "does not isolate panics, native-library faults, or memory-safety faults from the application".
This review asks which faults take the application down, who is exposed, and what the code already
offers as alternatives. It proposes no new `unsafe` and no ABI change.

## Scope and method

- **Read:** [feature 33](../features/33-native-core-bridge.md), feature 28, the bridge entry
  points in `apps/loopback/src/ffi.rs`, the panic guard in `engine/runtime/src/execute/panic.rs`,
  the workspace build profiles in `Cargo.toml`, the native Host build step in
  `.github/workflows/release.yml`, the CLI child-Host launcher in `apps/cli/src/local.rs`, the Host
  binaries under `apps/loopback/src/bin/`, and the TypeScript SDK guide.
- **Executed:** text searches for process exits, global handlers, and unwind guards. No fault was
  injected into a running embedded Host.
- **Web research:** none.

Memory-safety review of the bridge itself is in the
[concurrency and unsafe review](concurrency-and-unsafe-review.md); memory and backlog bounds are in
the [resource limits review](resource-limits-and-exhaustion.md). Library size is in the
[distribution footprint review](distribution-footprint.md).

## What is and is not contained

| Fault | In-process outcome | Evidence | Confidence |
| --- | --- | --- | --- |
| Panic inside a bridge call | Contained: status 4 and an error buffer | `ffi_guard` with `catch_unwind` in `ffi.rs`; feature 33 | verified |
| Panic inside a node operator | Contained as a node failure when the build unwinds | `guarded` in `execute/panic.rs` | verified |
| Any panic when the binary is built with `panic = "abort"` | The whole application aborts | `panic_strategy_is_unwind` is only asserted in a test; the shipped native library is built with `--release`, whose profile sets `panic = "unwind"`; a Rust consumer chooses its own profile | verified for the profiles; inferred for the outcome |
| Panic while unwinding (double panic) | Abort | Rust semantics | inferred |
| Segmentation fault or illegal instruction in native or `unsafe` code | The application dies | No process boundary exists | inferred |
| Stack overflow | The application dies | Rust aborts on guard-page hit; document depth limits reduce the risk | inferred |
| Allocation failure or memory exhaustion | The application dies or is killed by the OS | Host and application share one heap | inferred |
| Host shutdown timeout | Status 5; "shutdown continues in the background" in the same process | feature 33 `stop` | verified |
| Incompatible second runtime | Rejected; the library "is loaded once and cannot be unloaded" | feature 33 | verified |
| Sidecar plugin crash | Contained: sidecars are separate processes | `plugins/host`, feature 17 | verified by architecture |

A search of `apps/loopback/src`, `hosting/src`, `engine/runtime/src`, `sdk/rust/src`, and
`transport/src` found no call that exits or aborts the process and no installation of a global
panic hook, signal handler, tracing subscriber, or metrics recorder in non-test code.

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| EMB-01 | P1 | Memory is the realistic way an embedded Host takes its application down, and no per-Host memory budget exists. | No |
| EMB-02 | P1 | A Rust consumer that builds with `panic = "abort"` loses operator panic containment without warning. | Document |
| EMB-03 | P2 | Feature 28's wording overstates the panic risk and understates the memory and abort risk. | No |
| EMB-04 | P2 | A process-isolated local mode is one step away in code but is not offered by the SDKs. | No |
| EMB-05 | P3 | Feature 33 describes five SDKs and has an empty "Equivalence and evidence" section. | No |

### EMB-01 — Shared heap, no budget

**Evidence:** The Host runs on threads started by `start_thread` inside the consumer process
(`apps/loopback/src/ffi.rs`). Host limits bound individual inputs and queues (see the resource
limits review and [RFC CAP-00](../RFC/RFC-CAP-00-resource-limits-and-backlog-policy.md)); no option
that caps total Host memory was found in the generated Host option sections listed in the
TypeScript SDK guide.

**Confidence:** inferred; no memory test was run.

**Impact:** A Node.js API server that embeds Flektor shares its heap and its container memory limit
with every in-flight workflow payload. A workflow that fans out over large items can get the HTTP
server killed by the container runtime.

**Proposal:** Track a total retained-payload admission bound in EMB-00. CAP-00 sets per-resource
limits and bounds native startup registrations, but it does not cap total Host memory. Effort M.
Runtime configuration key (feature 24 inventory).

### EMB-02 — Panic strategy is the consumer's choice in Rust

**Evidence:** `guarded` relies on `catch_unwind`. `panic_strategy_is_unwind()` returns
`cfg!(panic = "unwind")` and is referenced only by a test in the same module. The workspace's own
`release-size` profile sets `panic = "abort"`. Rust `Flektor::create` runs the Host inside the
consumer's binary and therefore under the consumer's profile.

**Confidence:** verified for the code; inferred for the outcome.

**Impact:** Rust services that use `panic = "abort"` for binary size. One panicking operator or
plugin handler ends the service instead of failing one node.

**Proposal:** Report the panic strategy in Host status and log a warning at startup when it is
`abort`; state the requirement in the Rust SDK guide. Effort S. Additive status field.

### EMB-03 — Risk wording

**Evidence:** Feature 28 groups panics with native faults. The table above shows panics are
contained at both the bridge and operator boundaries in the shipped library.

**Confidence:** verified.

**Impact:** Evaluators may reject embedded mode for a risk that is mostly mitigated, and miss the
one that is not (EMB-01).

**Proposal:** Record this as a documentation correction for feature 28: separate "contained when
unwinding" from "not isolated: aborts, native faults, memory". Effort S.

### EMB-04 — Options for process isolation

The SDK already performs every workflow operation over an authenticated loopback connection, and
the bridge only manages lifecycle (feature 33, "Current limits"). That makes the Host's location
almost transparent to the session.

| Option | What exists | Latency | Size | Complexity |
| --- | --- | --- | --- | --- |
| A. In-process (today) | `Flektor.create`, bridge ABI 2.1 | Startup p50 about 1.2–1.7 ms and shutdown about 0.5 ms per feature 33; operations over loopback | One native library per target | Lowest; no isolation |
| B. SDK-managed child Host | `flektor-engine-host` binary; `LocalHostProcess` in `apps/cli/src/local.rs` already spawns a Host, reads its endpoint and token, and supervises it for `flektorctl dev` | Same per-operation path; startup adds a process spawn (not measured) | An executable per target in addition to, or instead of, the library | Orphan cleanup, parent-death handling, token handoff, Windows process groups; local port adapters must keep working across the process boundary (not verified) |
| C. Shared local server | `Flektor.connect` to a Host started by the operator or `flektorctl dev` | Same per-operation path | No runtime in the application | Operator owns lifecycle, credentials, and contract-digest alignment (EVO-06 in the evolution review) |
| D. Keep in-process, move risky work out | Sidecar plugins are already separate processes with Linux sandboxing | Per-call sidecar overhead | Sidecar artifacts | Does not address memory or aborts in Core |

**Evidence:** files named in the table.

**Confidence:** verified that the pieces exist; inferred that option B needs no ABI change, because
it would bypass the bridge and reuse `connect`.

**Impact:** Users who run Flektor inside a customer-facing server or a desktop application.

**Proposal:** Offer option B as an explicit `isolation: "process"` choice on managed creation,
defaulting to today's behavior. Effort M–L. Additive SDK option and a new release artifact; no
bridge ABI change and no new `unsafe`. Worth an RFC because it changes packaging.

### EMB-05 — Feature 33 inconsistencies

**Evidence:** Feature 33 says "All five SDKs report the same stable codes", lists Python, Kotlin,
Java, and Go loaders, and has an empty "Equivalence and evidence" heading. `sdk/README.md` lists two
SDKs.

**Confidence:** verified.

**Impact:** Readers cannot tell which bridge consumers exist. See DX-01 in the
[SDK developer experience review](sdk-developer-experience.md).

**Proposal:** Record as a documentation correction for feature 33. Effort S.

## Who is exposed

| Deployment | Exposure | Recommended mode today |
| --- | --- | --- |
| Local development and tests | Low consequence | In-process |
| CLI tools and batch jobs | Process ends with the job anyway | In-process |
| API server embedding Flektor | High: one fault or memory spike drops unrelated requests | Remote Host (`connect`) |
| Desktop or edge application | High consequence, and native download and loopback permission are required | Remote Host or wait for option B |
| Multi-tenant SaaS | See the [multi-tenancy requirements review](multi-tenancy-requirements.md) | Separate Hosts |

## Not established

- Behavior under a real native fault, stack overflow, or memory exhaustion.
- Whether TypeScript local port adapters work when the Host is another process.
- Child-process startup latency and memory compared with the in-process figures in feature 33.
- Which in-process operators link native libraries that could fault.
- Open product question: is embedded mode a production deployment or a development convenience?
  The answer decides whether option B is P1 or P3.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Embedded memory admission bound | EMB-01 | M | Runtime config | No | EMB-00 |
| P1 | Surface and document the panic strategy | EMB-02 | S | Status field | Documentation yes | No |
| P2 | Process-isolated managed Host option | EMB-04 | M–L | SDK option, release artifact | No | Yes |
| P2 | Correct feature 28 wording | EMB-03 | S | None | No | No |
| P3 | Correct feature 33 | EMB-05 | S | None | No | No |
