# Resource limits and exhaustion review

Reviewed on 2026-11-15. This is an inventory of selected admission and allocation boundaries, not
a complete memory or capacity benchmark. Values below are defaults or hard maxima in source; a
deployment can have tighter effective limits.

## Scope and input trust model

The review covered listener bodies and messages, schema and expression validation, plugin protocol
and package extraction, local supervisor and secret files, S3 blob transfer, durable timeline and
outbox growth, selected caches, task concurrency, and production unbounded Tokio channels.

Network input is expected to arrive through an authenticated Host listener; the documented Host
model has one trusted tenant, but authenticated clients can still submit work within the exposed
API. Plugin inputs can be less trusted and are bounded by plugin protocol and package limits.
Filesystem entries and secret files are operator/local-host inputs; their permissions and directory
ownership matter. Persistent database backlog is a disk/capacity concern even when each in-memory
batch is bounded.

## Prioritized findings

| ID | Priority estimate | Finding | Prerequisites and scope | Evidence status |
| --- | --- | --- | --- | --- |
| RL-01 | P2 | File-backed secret reads previously had no byte ceiling after metadata/permission validation. | Operator-controlled local secret directory contains an unexpectedly large regular file. | CAP-00 enforces a configurable 1–1,024 KiB raw-byte ceiling, defaulting to 64 KiB, and reads at most max+1; exact, oversized, growth, UTF-8, redaction, and read-bound tests cover it. |
| RL-02 | P2 | The execution timeline had no enforced lifetime entry cap in the reviewed production call paths. | Long-lived workflow repeatedly appends durable events; PostgreSQL history is retained. | CAP-00 enforces the owner-selected 50,000-entry cap with one warning at 80%; failure terminal entries are exempt, and `continue_as_new` starts a fresh history. |
| RL-03 | P2, already tracked | Sidecar PID registry reads each record without byte/count limits and accumulates records in a Vec. | Host sweeps a supervisor registry root containing large or numerous record files. | Confirmed; already described by security-review SEC-02 and proposed RFC SEC-01. |
| RL-04 | P3 | The process-local startup cancellation mailbox previously used an unbounded channel per active startup. | Local FFI caller repeatedly signals a still-registered startup ID before the startup thread removes it. | CAP-00 coalesces repeated cancellation and caps active Host registrations at four per process. Source tests cover repeated cancellation and registration release; the Windows package test is pending because `protoc.exe` exits with OS error 623. |
| RL-05 | P2 | PostgreSQL outboxes bound lease batches but do not impose a global total backlog cap in the reviewed application code. | Durable consumers remain unavailable long enough for obligations to accumulate. | CAP-00 observes six durable outboxes, warns at five minutes, pauses new starts at 30 minutes, and resumes below five minutes. Accepted work is retained. |

### RL-01 — File-backed secret read ceiling

**Evidence and disposition.** Before CAP-00, **FileSecretProvider::read_secret** opened the
validated secret name without following the final symlink, inspected metadata from the open
descriptor, rejected non-regular files and insecure permissions, then called read_to_end on an
empty Vec. CAP-00 now defaults to 64 KiB and reads at most the configured maximum + 1 byte before
UTF-8 conversion. The file provider accepts 1 byte through 1 MiB; an oversized file returns a
typed, content-free error. Host secret-value and total-secret limits may be lower.

**Condition and impact.** A local operator error or a local actor with write access to the secret
root can make each resolution allocate the entire file and construct a String/SecretString before
returning. Network reach alone is insufficient; the configured file provider and writable secret
path are prerequisites.

**Remediation.** Implemented by CAP-00. The cap is independent of the secret reference name and
uses the opened handle rather than a pre-read file length.

**Acceptance checks.** CAP-00 adds exact-limit success, one-byte-over rejection, deterministic
growth-during-read coverage, invalid UTF-8 at the boundary, redacted error checks, and synthetic
reader assertions that consumption stops at max+1 bytes.

Source: [infrastructure/secrets/file/src/lib.rs, FileSecretProvider::read_secret](../../hosting/src/secrets/file/mod.rs).

### RL-02 — Timeline lifetime growth had no enforced cap

**Baseline evidence.** At the reviewed baseline, **Timeline::push** and **Timeline::extend** appended
to an Arc<Vec<TimelineEntry>> without an intrinsic maximum. LimitSet declared
timeline_append_entries and **guard_timeline_append**, but the Rust workspace search found
production references only to the method definition and its unit tests. Similarly, view_bytes exists
in LimitSet and is normalized against transport_bytes, but no production field read was found in the
reviewed Rust search. Runtime configuration selected Enforce by default, while bare
LimitSet::default used Observe; an enforcing mode did not itself apply a guard at call sites.

**Condition and impact.** Before CAP-00, a long-lived workflow could keep appending timeline events
across transitions. Each entry was retained in the current view and persisted event/history
projections. This was a capacity and long-run latency risk, not evidence of a remote
memory-exhaustion exploit.

**Remediation and disposition.** CAP-00 enforces the 50,000-entry lifetime cap before a completion
transition is materialized or committed. It journals one warning at 80%, exposes the flag through
execution status and trace, and increments a bounded counter. The over-cap transition becomes a
terminal `EXECUTION_HISTORY_LIMIT` failure; its own terminal failure entries remain recordable. No
history is truncated. Long-running loops and waits use `continue_as_new` and carry declared state.

**Acceptance checks.** Runtime production-path tests cover exact-limit commit, over-limit failure,
terminal failure entries, one-time warning, and duplicate-completion replay equivalence. Repository
fixtures sampled during CAP-00 include zero entries in `apps/cli/tests/fixtures/introspection-snapshot.json`
and one entry in `contracts/1.0.0/fixtures/incident-upgrade.json`; these examples are not workload
percentiles or a basis for the chosen owner default. The RFC status records platform validation.

Sources: [engine/domain/src/state/snapshot/durable.rs, Timeline::push and Timeline::extend](../../engine/host-api/src/domain/state/snapshot/durable.rs) and [engine/domain/src/workflow/limits.rs, LimitSet::guard_timeline_append](../../engine/host-api/src/domain/workflow/limits.rs).

### RL-03 — Sidecar registry file and record count bounds

**Evidence.** **PluginPidRegistry::remove** uses fs::read on one record. **PluginPidRegistry::read_records**
iterates every matching .pid entry, reads each entire file, deserializes it, and accumulates accepted
records in a Vec. The existing sweep tests cover process identity, stale records, and PID reuse, but
not record byte size or registry entry count.

**Condition and impact.** A sweep over an unexpectedly large supervisor root can allocate in
proportion to total record bytes and file count. The root is local supervisor state, not a network
body. Restricting the root to the Host account and validating a per-record/count budget are the
relevant trust controls.

**Remediation.** Add a bounded record reader and a maximum scan count/total bytes. Reject or skip an
oversized record without reading it into an unbounded Vec. Preserve stale-process recovery and
report rejected-record counts through bounded diagnostics.

**Acceptance checks.** Cover exact-size and oversize records, a large number of small files, a file
changed while being read, and malformed JSON. Assert bounded bytes read and that valid later records
still receive the documented sweep behavior.

Source: [plugins/host/src/plugin_host/supervisor/pid_registry.rs, PluginPidRegistry::remove and read_records](../../hosting/src/plugin_host/supervisor/pid_registry.rs). Existing coverage: [docs/analysis/security-review.md, SEC-02](security-review.md#sec-02-recovery-trusts-attacker-created-process-records) and [docs/RFC/RFC-SEC-01-private-sidecar-lifecycle.md](../RFC/RFC-SEC-01-private-sidecar-lifecycle.md).

This resource issue is already present in **security-review.md SEC-02** and in proposed
**RFC-SEC-01**, whose status says the design is not implemented. This report adds no new exploitation
claim and does not duplicate the security finding.

### RL-04 — Startup cancellation used an unbounded channel

**Evidence and disposition.** Before CAP-00, **start_thread** created a Tokio unbounded channel for
startup cancellation and stored its sender in the process-local STARTUP_CANCELLATIONS map. CAP-00
replaces that queue with one `watch<bool>` value per registered ID and caps active native Host
registrations at four per process. The registry still removes an entry when startup completes or is
cancelled.

**Condition and impact.** Repeated local cancellation calls previously could enqueue additional
unit values while the start registration remained visible. They now update one boolean, and repeated
signals do not advance the watch version after cancellation is already set. Each registration
remains bounded by its startup timeout (30 seconds by default, 300 seconds maximum), with the
four-registration process ceiling as an additional bound.

**Remediation.** Implemented by CAP-00 with a coalesced watch boolean and a four-Host process limit.

**Acceptance checks.** CAP-00 tests concurrent repeated cancellation, no pending watch change after
the value is observed, startup timeout wake-up, and startup ID reservation/removal.

Source: [apps/loopback/src/lib.rs, STARTUP_CANCELLATIONS, StartupRegistration::drop, and cancel_startup](../../apps/loopback/src/lib.rs).

### RL-05 — Durable backlog has batch bounds but no global cap

**Evidence and disposition.** **PostgresJobOutbox::lease_pending** rejects a request above the
maximum batch and limits its scan window; **PostgresStorage::append_outbox** checks the number of
payloads in one transition. CAP-00 exposes count and oldest age for six durable outboxes with a
bounded `outbox` label. The Host warns at five minutes, pauses new starts at 30 minutes, and resumes
when all oldest pending ages are below five minutes. CAP-00 does not add a total row or database-disk
rejection threshold.

**Condition and impact.** If Kafka or another durable consumer remains unavailable while new work
continues to commit, per-transition bounds still allow pending rows to accumulate on PostgreSQL
storage. This is a persistent capacity risk, not unbounded in-process allocation.

**Remediation.** CAP-00 keeps PostgreSQL disk capacity operator-owned and pauses only new starts based
on oldest pending age. Running executions continue and accepted obligations are never dropped.
Restore the unavailable consumer, allow durable work to drain, and verify backlog recovery; never
delete accepted obligations to reduce storage.

**Acceptance checks.** PostgreSQL outbox tests exercise all six observations; admission tests cover
warning, pause, recovery, and retryable rejection. Metrics use bounded outbox names, not execution,
request, tenant, or idempotency identifiers. OPS-01 WP2 owns the starting alert rule. No sustained-load
or disk-exhaustion campaign is claimed.

Sources: [infrastructure/storage/postgres/src/job_outbox.rs, PostgresJobOutbox::lease_pending](../../hosting/src/storage_postgres_implementation/job_outbox.rs), [infrastructure/storage/postgres/src/execution.rs, PostgresStorage::append_outbox](../../hosting/src/storage_postgres_implementation/execution.rs), and [docs/operations/runbooks.md, Growing outbox](../operations/runbooks.md).

## Input and structure limits

| Point of entry or retained structure | Current cap and enforcement point | On excess | Test/evidence |
| --- | --- | --- | --- |
| Connect JSON request body | Default 16 MiB and 30-second body-read timeout; ConnectJson handler passes the cap to to_bytes. | Body read fails before JSON dispatch. | Connect JSON handler tests; default in ServerTransportLimits/operational limits. |
| Engine gRPC message and stream | Default message 16 MiB, stream chunk 1 MiB, HTTP/2 concurrent streams 64 and server concurrency per connection 128; Tonic applies decode/encode caps. | Decode or handler validation fails; a single connection cannot exceed its configured stream ceiling. | ServerTransportLimits normalization and server tests. These are per-connection limits, not a global client/connection count. |
| Workflow document and graph | Document 4 MiB; graph max nodes 8,192 and edges 65,536; document depth/arrays use depth 64 and 10,000 items. | Validation rejects the document/shape. | Domain document shape tests and workflow validation tests. |
| JSON Schema | Schema 1 MiB, instance 4 MiB, schema/ref depth 64/16, validation steps 1,000,000, error count 32. | Validator returns bounded diagnostics and stops validation. | plugins/api JSON Schema validator tests. Some measurements run after a Value already exists; upstream transport limits bound network body bytes. |
| Expression evaluation | Lite expression nesting depth 64; array traversal 10,000 items; selected join output cap 64 KiB. | Expression/operator returns a deterministic size/depth error. | engine/expressions unit tests exercise over-limit depth/items. |
| Plugin RPC payloads and progress | Payload 4 MiB; execute stream at most 1,024 events and 16 MiB buffered bytes; gRPC envelope allows a fixed margin. | Protocol validation rejects oversized payload/stream. | plugins/host protocol tests cover exact and over-limit messages. |
| Plugin archive install | Compressed archive 64 MiB; 512 archive entries; 256 regular files; unpacked regular-file bytes 256 MiB plus bounded metadata; each initial entry buffer is capped at 64 KiB. The zstd/tar reader is capped while streaming. | Package is rejected before exceeding the decompressed limit. | Installer archive limit and truncated/expanded archive tests; fuzz profile reduces limits to 1 MiB compressed and 8 MiB unpacked. The input slice itself has already been allocated by its caller. |
| S3 blob object | Default BlobStore ceiling 16 MiB; PUT checks input length and GET streams response bytes under max_blob_bytes. S3 object-client response bodies for errors/listing are separately capped. | Upload/download is rejected; integrity hash is checked before a fetched blob is returned. | S3 client bounded body reader and BlobRef validation; no relay crash test identified. |
| Project and lock files | 1 MiB project and 8 MiB lock file; metadata checked before fs::read, then parsed input is also validated. | File is rejected when metadata/input exceeds cap. | Project parser size tests. A concurrent local grow-after-metadata race was not tested. |
| File-backed secret | 64 KiB default; configurable from 1 byte to 1 MiB. The opened descriptor is read to max+1 before UTF-8 conversion. | `SECRET_RESOLUTION_LIMIT_EXCEEDED`; content is not included in the error. | Exact, max+1, concurrent growth, invalid UTF-8, redaction, and bounded-reader tests; see RL-01. |
| Sidecar PID registry | No per-file or total scan cap found in read_records/remove; record Vec grows for accepted entries. | Memory and sweep work scale with bytes and matching entries. | Existing stale/reused-PID tests; no size/count cap test. Existing SEC-02/RFC-SEC-01 coverage. |
| Durable timeline | 50,000 entries per execution; one `history.limit_warning` entry at 80%. Completion planner projects entries before materializing the larger view. | The over-cap completion commits the terminal `EXECUTION_HISTORY_LIMIT` failure; its own failure terminal entries are exempt. No truncation occurs. | Runtime production-path exact, over-limit, warning-once, terminal-exemption, and replay-equivalence tests. `continue_as_new` is the supported history reset. |
| Runtime caches | Compiler/validated-document caches are LRU; defaults are bounded and runtime configuration max is 4,096. Sampling cache has 4,096 slots; redaction-plan cache 256. | Old entries are evicted. | Cache capacity config tests. |
| PostgreSQL durable outboxes | Six bounded outbox kinds expose pending count and oldest age. Warn at 5 minutes; pause new starts at 30 minutes; resume once every oldest pending age is below 5 minutes. No global row or disk cap is imposed. | New starts fail retryably with `HOST_BACKLOG_PRESSURE`; running transitions and accepted obligations continue. | PostgreSQL observation tests and admission warning/pause/recovery tests; the runbook keeps storage capacity operator-owned. |
| Host listeners | 1,024 accepted connections per engine, control, admin, worker, and ingress listener by default. The worker shares the engine socket. | New connections are refused at accept time and counted; established streams remain open. | Source tests cover capacity, release, Host status, ingress status, and worker-stream survival; the Windows worker-stream test is pending because `protoc.exe` exits with OS error 623. |
| Native loopback Host registrations | Four active or starting Hosts per process. | The next start returns the existing invalid-argument status without blocking; stopping or cancelling releases the slot. | Loopback process-cap and slot-release tests. |
| In-memory admission/stream work | Runtime defaults include 64 concurrent streams, 1,024 batch requests, 64 in-flight messages per workflow, and 1,024 per scope. | Admission rejects or backpressures beyond configured limits. | Runtime configuration registry and engine transport tests. |

## Correct behavior verified in source

- HTTP bodies, gRPC frames, stream chunks, plugin payloads, archive decompression, schema work,
  expression recursion, and S3 blob reads have explicit limits in their owning layers.
- The installer applies its decompression cap while reading the zstd/tar stream, not only after
  materializing the full decompressed archive.
- Runtime caches and outbox lease batches are bounded. Durable backlog is observed by age and count;
  only new starts pause, while accepted work remains durable.
- The six durable-outbox metrics use a bounded `outbox` label. The Host readiness note reports warning
  or pause state without execution, request, tenant, or idempotency identifiers.
- Loopback cancellation uses one coalesced watch value per ID and active Host startup registrations
  are capped at four per process; test fixtures may still use unbounded channels.

## Potential security report

No new unauthenticated network path was identified in this resource review. The supervisor registry
condition noted above is already raised as SEC-02 in the existing security review; it is not
reproduced or re-triaged here. If the Security maintainer considers that existing candidate a
confirmed vulnerability under SECURITY.md, route it through that process rather than treating this
capacity report or proposed RFC-SEC-01 as a security disposition.

## Existing RFC overlap

**RFC PERF-02** ([RFC](../RFC/RFC-PERF-02-durable-history-and-commit.md)) covers the performance cost
of durable history growth, including commit/replay history work; CAP-00 separately enforces the
owner-selected lifetime cap. **RFC PERF-05** ([RFC](../RFC/RFC-PERF-05-streams-flow-control-outbox-entities.md))
covers stream/outbox optimization and bounded windows; CAP-00 owns the age-based admission response.
**RFC-SEC-01** ([RFC](../RFC/RFC-SEC-01-private-sidecar-lifecycle.md)) owns private sidecar-root and
registry validation; CAP-00 does not change that security boundary.

## Owner decisions closed

The product owner closed the CAP-00 gates on 2026-11-16: file secrets default to 64 KiB with a
configurable 1 MiB maximum; execution histories cap at 50,000 with one warning at 80%; oldest pending
outbox age warns at five minutes, pauses new starts at 30 minutes, and recovers below five minutes;
each Host listener caps at 1,024 accepted connections; and the native bridge allows four active or
starting Hosts per process. A proxy remains recommended for non-loopback deployment but is not
required to provide this per-listener capacity ceiling. OPS-01 WP2 owns the starting alert rule.

## Evidence and limitations

Symbols read include **FileSecretProvider::read_secret**, **PluginPidRegistry::remove**,
**PluginPidRegistry::read_records**, **Timeline::push**, **Timeline::extend**,
**LimitSet::guard_timeline_append**, **LimitSet::measure**, **ServerTransportLimits::normalize**,
**PluginInstaller::unpack_tar_zst**, **S3BlobStore::put_if_absent**, **S3Client::read_limited_body**,
**WorkflowLabelGuard::label**, **cancel_startup**, **PostgresJobOutbox::observe_durable_outboxes**,
and **ListenerConnectionBudget**. The repository examples inspected had empty or one-entry histories;
the scan found no raw secret payload fixture whose byte size could represent an operational workload.
No memory benchmark, adversarial network load test, or sustained backlog/disk campaign was run.
Limits can vary by runtime configuration and deployment. Any item described as “not found” is scoped
to the inspected workspace source and is not a proof about external proxies, OS quotas, or every
adapter.
