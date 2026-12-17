# Measurement: PERF-12 B39 120-node cell under concurrent load, host profile

- Commit: `45049a993a6dc988133ba5c6bbef0eb533cc66fc` (dirty: false); runtime code matches
  `8254ea63` (PERF-12 WP7)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
  with `CARGO_PROFILE_RELEASE_STRIP=none` and `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`
- Machine: Apple M5 Pro, 18 logical cores, macOS 27.0.1, run directly on the host (no container
  and no cgroup limit)
- Features: `decision-workflow,campaign-metrics`
- Phase: diagnosis after WP7; single runs

The PERF-12 WP7 container cell
([record](2026-11-30-perf-12-wp7-b39-120n-container.md)) gained only 10% throughput although
sequential CPU per execution fell 43%. These runs reproduce the cell's load on the host to attribute
the cost that appears only with concurrent executions. The workload is the B39 `decision_load` lane
with 120 nodes, 10-KiB responses, the default external latency profile (80/200/300 ms), 25 target
offers/s, 25 clients, a 30-second warmup, and a 120-second steady-state window. The macOS sampler
was attached for 30 seconds at a 1-ms interval from the 75th second. Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

A matching profile inside the Linux container was not taken: building the profiling image failed
when the host disk filled, and Docker Desktop's storage reported I/O errors afterwards.


> **Note (2026-11-30):** these runs used the harness `campaign-metrics` feature, which also enabled
> `flektor-sdk/testing`; the volatile store then records every transition with full before and after
> views, which inflates CPU, view-clone, and commit costs. See the
> [stage timers under load record](2026-11-30-perf-12-wp8-stage-timers-under-load.md).

## Command

```sh
FLEKTOR_BENCH_WORKER_CONCURRENCY=16 FLEKTOR_BENCH_LANE=decision_load FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_WARMUP=30 FLEKTOR_BENCH_SECONDS=120 \
decision_workflow_benchmark --output target/profiling/perf12-load-host-c16-120n-10k.json &
sample "$!" 30 1 -mayDie -file target/profiling/perf12-load-host-c16-sample-120n-10k.txt
```

The second run omitted `FLEKTOR_BENCH_WORKER_CONCURRENCY`, so the Host derived 72 workers from 18
cores.

## Results

| Run | Workers | Admitted | Rejected | Success / error | Errors by code | Success/s | Engine overhead p50 / p95 / p99 ms | Process CPU s | Cores used | CPU s per execution | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Host, 16 workers | 16 | 613 | 2,376 | 450 / 163 | `ADAPTER_FAILED` 163 | 3.650 | 5,597.0 / 9,618.2 / 10,171.0 | 213.8 | 1.73 | 0.349 | 13,091 |
| Host, 72 workers | 72 | 576 | 2,184 | 450 / 126 | `ADAPTER_FAILED` 124; `EXECUTION_CONFLICT` 2 | 3.665 | 5,217.9 / 11,607.9 / 13,195.8 | 261.5 | 2.13 | 0.454 | 9,246 |
| Container after WP7 (reference) | 16 | 1,688 | 11,505 | 1,651 / 37 | `ADAPTER_FAILED` 37 | 2.734 | 8,279.8 / 11,007.0 / 13,217.0 | 1,655.9 | 2.74 | 0.981 | 1,755 |

The harness rejects an offer when all 25 clients are busy, so success throughput is bounded by
25 divided by end-to-end latency. Sequentially, a 120-node execution takes 0.21 s end to end and
0.22 s of CPU on this host ([WP7 record](2026-11-30-perf-12-wp7-redaction-plan-cache.md)); with 25
executions in flight its engine overhead rises to 5.2–5.6 s while the host uses only 1.7–2.1 of 18
cores. Raising workers from 16 to 72 does not change throughput (3.650/s and 3.665/s).

The host runs record far more `ADAPTER_FAILED` errors than the container (21–27% of admitted
executions against 2%) and a peak RSS of 9–13 GiB against 1.8 GiB. Neither was investigated;
both make the host runs a diagnostic, not a replacement for the container cell.

### Where blocked time goes

Blocked samples are stacks whose leaf is a mutex wait (`__psynch_mutexwait` or `__ulock_wait2`),
grouped by their nearest runtime callers.

| Caller | 72 workers | 16 workers |
| --- | ---: | ---: |
| Tenant activation admit and release: `StateStorePort::get` and `apply` on the tenant quota record | 30,659 (54%) | below 600 |
| `ExecutionJournalStore::commit_delta` waiting for the `VolatileStateStore` lock | 8,208 (14%) | 6,461 (28%) |
| Tenant operator authorization `revision` reading the state store | 5,930 (10%) | 852 (4%) |
| `ExecutionJournalStore::load` from `load_for_delivery` | 4,638 (8%) | 6,746 (29%) |
| Heartbeat `renew_claim` | 2,491 (4%) | 853 (4%) |
| Total blocked samples | 57,164 | 23,123 |

### Where CPU goes

| Category | Sequential (WP7) | 16 workers | 72 workers |
| --- | ---: | ---: | ---: |
| Tenant activation admit and release | 5.8% | 10.4% | 27.5% |
| View clone on load | 17.3% | 14.9% | 12.7% |
| Client and control path | 2.2% | 13.7% | 11.2% |
| Other engine job handling | 18.1% | 13.4% | 11.9% |
| Store commit (other) | 11.1% | 13.0% | 9.1% |
| Planner build and restore | 16.0% | 12.7% | 9.2% |
| `VolatileStateStore::apply_mutation` (inclusive) | 1.4% | 2.7% | 5.4% |

On-CPU samples: 17,527 sequential, 27,599 with 16 workers, and 30,768 with 72 workers.

## Source review

- `VolatileStateStore` keeps every state scope in one `Mutex<BTreeMap<(StateScope, StateKey),
  StateEntry>>` (`engine/runtime/src/local/volatile/state.rs`). `apply_mutation` holds that lock
  while it applies the batch and then iterates every entry in the store to return the entries of
  the mutated scope, cloning each one. The work under the lock grows with the total number of state
  entries, not with the mutation.
- Tenant activation admission keeps one `TenantQuotaRecord` per organization as a JSON state entry
  holding every in-flight execution and activation (`engine/adapters/src/flow_control.rs`). Every
  activation's admit and release reads the entry, deserializes the whole record, updates it,
  serializes it, and writes it back with a compare-and-set retried up to `MAX_CAS_ATTEMPTS` times.
  All activations of all executions of a tenant contend on that entry and on the global state lock;
  the two `EXECUTION_CONFLICT` errors at 72 workers are consistent with exhausted retries.
- `commit_delta` applies the delta's state mutation through the same global lock while it holds the
  execution's view entry, so contention on shared state also extends the per-execution lane wait.

## Interpretation

- Under concurrent load the engine's latency is dominated by waiting, not by CPU: the host has idle
  cores, and more workers do not raise throughput.
- The waiting concentrates on process-wide shared state: the single `VolatileStateStore` mutex and
  the per-tenant quota record updated twice per activation. With more workers the tenant record
  becomes the main contention point; with 16, the state lock taken inside `commit_delta` and the
  journal load are.
- In the container the same load costs 0.98 s of CPU per execution against 0.35 s on the host. The
  cause of that difference is not established; a profile inside the container is still required.

Raw files: `target/profiling/perf12-load-host-120n-10k.json`,
`target/profiling/perf12-load-host-c16-120n-10k.json`,
`target/profiling/perf12-load-host-sample-120n-10k.txt`, and
`target/profiling/perf12-load-host-c16-sample-120n-10k.txt`.

Verdict: confirmed that shared-state contention, not per-activation CPU, bounds latency under
concurrent load on the host. Container attribution is pending.
