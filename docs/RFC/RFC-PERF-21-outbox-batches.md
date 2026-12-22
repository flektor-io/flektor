# RFC PERF-21 · Batch transition jobs in the PostgreSQL outbox

**Implemented · Host PostgreSQL · Fan-out · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[append_outbox](../../hosting/src/storage_postgres_implementation/execution.rs) counts all
effect classes against the [4,096 limit](../../hosting/src/storage_postgres_implementation/storage.rs).
[append_transition_jobs_on](../../hosting/src/storage_postgres_implementation/job_outbox.rs)
loads scope once, then awaits one insert per job and converted message. The item index
continues across both lists. Identity includes the run, transition and index. Inserts
ignore duplicate job IDs.

With J job rows and batch size L, insert calls can fall from J to ceil(J/L) when byte
limits permit. At 1,000 jobs and L = 128 that is eight inserts. Row and index work remains
linear. Scope lookup and other effects are outside this count.

## Proposed work

1. Keep the empty and single-row paths. Extract a shared row preparation routine retaining
   the existing identity encoding and error classification. Preserve global item indexes
   across chunks, including the boundary between jobs and converted messages.
2. Bind values in bounded multi-row inserts using existing SQL support. Limit rows,
   parameters and encoded bytes. Avoid collecting the entire fan-out twice. Preserve
   timestamps, scoped keys, conflict handling and the enclosing commit transaction.
3. Benchmark 16, 64 and 128 rows per chunk. Coordinate with PERF-20 for scope reuse and
   PERF-27 for payload ownership. Do not split one transition into independent commits.

## Acceptance and rollback

Test 0, 1, L−1, L, L+1 and the configured maximum including mixed effects. Compare row
contents and delivery order to the single-row path. Inject conversion failure and database
failure after a successful chunk, then retry the same transition. Require no partial
publication or new job IDs. Record insert calls, temporary bytes, lock time and throughput
under fan-out and single-job controls. Restore individual inserts if batch memory or
single-job latency outweighs the gain.

## Implementation record

`append_transition_jobs_on` stores the jobs of a transition with one `INSERT ... SELECT` per batch.
The job ids, indexes, and payloads travel as arrays, so the statement text does not depend on the
number of jobs. A batch holds up to 128 jobs and 1 MiB of payload; a larger job travels alone. The
scope comes from the execution row in the same statement, so every transition with a job saves the
separate scope query. Payloads are serialized to text once, without an intermediate JSON tree.

Indexes continue across batches and across direct jobs and converted messages. Job ids, stored
payloads, the enclosing transaction, and duplicate handling did not change.

A job without a delay is now due at the earlier of the client time and the server time. PostgreSQL
decides which jobs are due with its own clock, so a client clock ahead of the server delayed every
step by the difference. It also made tests fail that read a job right after they stored it.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres -- --ignored --nocapture measure_fan_out`; PostgreSQL 11 in Docker on the same Mac, 1 KiB of input per job, development build, one run per version. The slow network is a TCP proxy that delays each direction |
| Correctness | Three tests passed on the previous code and pass on this one: ids, indexes, payloads, and scope for 0 to 305 jobs with converted messages; no partial write when a job in the second batch is rejected; payloads above the batch limit |
| Performance | See the table |
| Deployment | No migration or format change. Mixed versions can share a database |

p50 of one commit, for 60, 60, 30, 12, and 5 commits from the first row to the last:

| Jobs | Local | Slow network, 7.4 to 7.9 ms per exchange |
| ---: | ---: | ---: |
| 0 | 1.66 → 1.52 ms | 42.9 → 41.9 ms |
| 1 | 1.94 → 1.74 ms (−10 %) | 51.7 → 47.1 ms (−9 %) |
| 16 | 4.85 → 2.42 ms (−50 %) | 123.0 → 48.9 ms (−60 %) |
| 128 | 27.2 → 7.4 ms (−73 %) | 629.6 → 60.5 ms (−90 %) |
| 1,024 | 205.9 → 53.1 ms (−74 %) | 4,627.9 → 160.2 ms (−97 %) |

The row without jobs does not use this code, and its difference shows the noise. Batches of 16 and
64 jobs, lock time, and concurrent commits were not compared.
