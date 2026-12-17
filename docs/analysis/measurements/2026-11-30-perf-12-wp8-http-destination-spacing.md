# Measurement: PERF-12 WP8 queue wait and HTTP destination spacing

- Commits: `9a658eb2` (queue, dispatch, and node-part timers) and `a2cb9fd9` (dirty: false for all
  recorded runs); the HTTP timing probes were temporary local patches, reverted after each run and
  not recorded as runs of a commit
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), targets `aarch64-unknown-linux-gnu` (container)
  and `aarch64-apple-darwin` (host), profile release
- Machine: Apple M5 Pro; Docker Desktop LinuxKit Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow,stage-metrics,alloc-jemalloc` (container), `decision-workflow,stage-metrics`
  (host probes)
- Phase: diagnosis; single runs

`9a658eb2` adds campaign timers for the volatile queue (enqueue to dequeue), worker dispatch
(delivery to `handle_job`), and three parts of each node attempt (context setup, input resolution,
operator run). Container runs use 120 nodes, 10-KiB responses, the default 80/200/300-ms external
latency, 25 offers/s, 25 clients, 4 vCPU / 8 GiB, a 30-second warmup, and a 180-second window.
Workload digest: `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Queue wait and operator time

Per activation, from `measurements[0].stagesPerExecution` divided by claims (118 under load, 120
sequential):

| Timer | Loaded (3.944 successes/s) | Sequential |
| --- | ---: | ---: |
| Queue wait (enqueue to dequeue) | 1,028.8 ms | 10.4 ms |
| Worker dispatch (delivery to `handle_job`) | 0.03 ms | 0.04 ms |
| Job handling | 32.9 ms | 31.0 ms |
| Operator run (`node.run`) | 28.9 ms | 27.9 ms |
| Node context and input resolution | 0.01 ms | 0.01 ms |
| Lane wait | 2.3 ms | 1.8 ms |

Under load each activation waits about one second in the queue for a worker. Workers are held for
about 33 ms per activation, almost all of it in the operator, so 16 workers complete at most about
485 activations per second; the cell completed 3.944 × 118 ≈ 465.

## Operator time by node type

A temporary probe printed the operator time of every attempt in a sequential host run (12
executions, 120 nodes) with the external latency set to 1 ms:

| Operator | Attempts | p50 ms | Mean ms |
| --- | ---: | ---: | ---: |
| `FLEKTOR.HTTP:REQUEST` | 216 | 94.01 | 95.59 |
| `FLEKTOR.ASSET:DECISION_TABLE` | 72 | 0.71 | 0.73 |
| `FLEKTOR.DATA:VALIDATE` | 144 | 0.03 | 0.04 |
| `MATCH` | 144 | 0.02 | 0.02 |
| `MAPPING` | 852 | 0.00 | 0.00 |

Further probes inside the HTTP provider (6 executions including warmup, 108 calls, 1-ms server latency) split one
HTTP call:

| Part | p50 ms | p95 ms |
| --- | ---: | ---: |
| Whole provider request path | 94.7 | 186.0 |
| `send_request` before `client.execute` | 91.7 | 185.6 |
| Wait in `DestinationLimit::acquire` | 90.3 | 184.5 |
| `client.execute` (send and response headers) | 2.6 | 7.5 |

Setting TCP_NODELAY on the fault server's connections did not change the time (93.2 ms p50).

## Cause

The HTTP provider limits each origin to 16 concurrent requests and spaces request starts by at
least 10 ms (`destination_interval`, about 100 requests per second), enforced in
`DestinationLimit::acquire` (`connectors/http/provider/src/provider/mod.rs`) while holding a
per-origin `tokio::sync::Mutex` for the whole sleep. B39 sends every HTTP call to one origin, the
fault server, so all executions share that spacing. A layer of parallel HTTP nodes therefore starts
its calls 10 ms apart even when the server answers in 1 ms, and under load every HTTP activation
holds a worker slot while it waits for its turn, which leaves the other activations in the queue.

The Host builds its own HTTP provider from the connector profile in
`sdk/rust/src/runtime/builder.rs` without destination settings; `provider_settings` covers SQL,
Python, Shell, Docker, Kubernetes, SSH, and cache providers but not HTTP. The limits cannot be
changed by configuration. `a2cb9fd9` set limits on the harness's own provider instance, which the
Host does not use: a probe showed the effective spacing stayed at 10 ms with the override set, so
the two container runs below did not remove the spacing, and `fdf06a44` reverts the knob.

| Run (both with spacing still active) | Success/s | Queue wait per activation | Operator run per activation |
| --- | ---: | ---: | ---: |
| Override 16 concurrent, 0 rps (not applied) | 3.938 | 1,044.6 ms | 29.0 ms |
| Override 64 concurrent, 0 rps (not applied) | 3.823 | 1,114.2 ms | 30.3 ms |

## Interpretation

- The bound on the B39 cell since the jemalloc change is the HTTP provider's per-origin spacing of
  10 ms combined with a single benchmark origin, not engine work: about 100 HTTP starts per second
  for the whole Host and roughly 18 HTTP calls per 120-node execution.
- The same limit applies to production workflows that call one origin many times (for example a
  single credit bureau): each Host starts at most about 100 requests per second per origin, and
  waiting activations hold worker slots.
- Validating the effect needs a way to set the limits: HTTP provider settings in the connector
  profile (a configuration contract change), or a benchmark topology with several origins.

Raw files: `target/profiling/perf12-wp8-parts-{load,sequential}-120n.json` and
`target/profiling/perf12-wp8-http-rps0-c{16,64}-120n.json`.

Verdict: cause identified (HTTP destination spacing). The effect of removing it is measured in the
[2026-12-01 record](2026-12-01-perf-12-wp8-http-destination-limits-b39-120n.md).
