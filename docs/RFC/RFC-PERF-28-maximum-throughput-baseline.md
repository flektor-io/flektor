# RFC PERF-28 · Measure the maximum throughput of every execution mode

**Proposed · P2 · Performance owners · Runs last, after every other change**

## Context and problem

Flektor has no comparable answer to "how many requests per second can it serve?". Earlier campaigns
compared one change with its baseline. They used different machines, loads and revisions, and most
covered one mode. TypeScript has fixed-load results only. Remote sessions, worker fleets and several
Hosts over PostgreSQL have no maximum request rate on record.

This RFC defines one final campaign. It measures each supported mode with the same workflows, on one
machine, with the same simulated hardware in Docker. The result is a baseline for later versions.
**It changes no product code.** Possible improvements are recorded, not implemented.

## Starting point and prerequisites

**First task** — List every open RFC that can change shipped runtime code, and record whether it is
closed or excluded from this baseline.

The official run starts only when all these conditions are true:

- Every RFC on that list is implemented, rejected or excluded in writing by its owner. This includes
  the STORAGE series, because it changes the PostgreSQL schema.
- The candidate is one clean commit with passing CI. All images are built from it once.
- The harness below is merged and has completed a short rehearsal of every cell.

Release tasks that change no shipped code do not block the campaign. The public launch does not
depend on it. If product code changes during the campaign, start again from the new commit.

Existing tools cover part of the work:

| Tool | Reuse | Gap |
| --- | --- | --- |
| [`run_stress.py`](../../apps/benchmarks/scripts/run_stress.py) | Ramp and sustainable-rate rule | Rates from 5/s to 256/s, Rust only, generator and fixture share the Host container |
| [Decision benchmark](../../apps/benchmarks/benches/decision_workflow_benchmark.rs) | Seeded graphs and external latency | Load runs inside the measured process |
| [TypeScript load](../../apps/benchmarks/typescript/decision-load.ts) | Same graph family, in-process and process isolation | One fixed rate per run |
| [Cluster harness](../../apps/tests/cluster-tests/tests/cluster_harness.rs) | Several real Hosts and a timer capacity matrix | Fixed arrival rate, no search for a maximum, no CPU limits |

## Proposed work

### 1. Modes

The [execution profiles](../operations/execution-profiles.md) define the supported modes. Measure
these, and do not invent other combinations:

| Mode | Topology | State |
| --- | --- | --- |
| M1 | Rust SDK, Host in the application process | Memory |
| M2 | TypeScript SDK on Bun, Host in the application process | Memory |
| M3 | TypeScript SDK on Node.js, Host in the application process | Memory |
| M4 | TypeScript SDK on Bun, Host in a child process | Memory |
| M5 | Remote session to one Host | Memory |
| M6 | One Host and two remote workers | Memory |
| M7 | Rust SDK, Host in the application process | PostgreSQL |
| M8 | TypeScript SDK on Bun, Host in the application process | PostgreSQL |
| M9 | Two Hosts that share one database | PostgreSQL |
| K1, K2 | Host-free kernel from Rust and TypeScript | None |

In M9, each client reads the result from the Host that accepted its start. The kernel has no Host,
HTTP or recovery, so report it in a separate table as runs per second. Never rank it against the Hosts.

### 2. Workflows

Each workflow answers one question. Generate all of them from fixed seeds and record their digests.

| Flow | Shape | Question |
| --- | --- | --- |
| F1 · Floor | One end node, less than 1 KiB | What does one request cost without any work? |
| F2 · Short rule | 10 mapping nodes in sequence, 1 KiB | How fast is a small synchronous rule? |
| F3 · Decision, no I/O | 40 nodes: mappings, validation, matches and decision tables | What is the CPU limit of the engine? |
| F4 · Decision with services | 40 nodes, 6 of them HTTP calls with 10 KiB responses | What does a typical integration support? |
| F5 · Large decision | 120 nodes, 18 of them HTTP calls with 10 KiB responses | How does the limit fall with graph size? |
| F6 · Fan-out | One node, 32 parallel branches, one join | What do scheduling and joins cost? |
| F7 · Large data | 10 mapping nodes in sequence, 64 KiB | When do copies and memory become the limit? |
| F8 · Application code | 5 nodes, one runs an application operation that returns a constant | What does crossing to the application or a worker cost? |
| F9 · Durable wait | Two mappings separated by a one-second timer | How many suspended executions can start and resume? |

F4 and F5 use the seeded external latency of the decision benchmark: 80, 200 and 300 ms at p50, p95
and p99. The HTTP provider admits 64 concurrent calls per Host, and configuration cannot raise that
capacity. With a mean latency near 100 ms, that is about 640 calls/s, or roughly 107 F4 and 36 F5
workflows/s per Host. This is an estimate. Report the calculated ceiling beside each result, so that
a connector limit is not presented as an engine limit. F3 exists to measure the engine without it.

Run only the marked cells. An empty cell is reported as "not measured", never as zero.

| Mode | F1 | F2 | F3 | F4 | F5 | F6 | F7 | F8 | F9 |
| --- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| M1 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | | ✓ |
| M2 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | |
| M3 | ✓ | | ✓ | ✓ | | | | ✓ | |
| M4 | ✓ | | ✓ | ✓ | | | ✓ | ✓ | |
| M5 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | | |
| M6 | | ✓ | | | | ✓ | | ✓ | |
| M7 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | | ✓ |
| M8 | ✓ | | ✓ | ✓ | | | | ✓ | ✓ |
| M9 | ✓ | | ✓ | ✓ | | ✓ | | | ✓ |

This gives 53 Host cells. In M6, the mapping nodes of F2 and the branches of F6 are dispatched to
the workers. The kernel runs F1, F2 and F6. If a mode rejects a marked flow, record the error and
the reason. Do not replace the flow with a different one.

### 3. Machine and simulated hardware

Use one physical machine for the whole campaign, with no other workload. Put each role in its own
container and give it whole physical cores, so that two roles never share a core:

| Role | CPU | Memory | Contents |
| --- | ---: | ---: | --- |
| System under test | 4 vCPU | 8 GiB | Application, Host and workers together |
| PostgreSQL | 4 vCPU | 4 GiB | Durable modes only |
| Load generator | 4 vCPU | 2 GiB | Sends requests and records results |
| Service fixture | 2 vCPU | 1 GiB | Answers the HTTP calls with seeded latency |

The 4 vCPU budget is the **total** for the system under test. M4 shares it between parent and child.
M6 gives 2 vCPU to the Host and 1 to each worker. M9 gives 2 vCPU to each Host. Split memory in the
same proportion. This compares topologies at equal cost. It does not show how Flektor scales when
hardware is added; that needs a larger machine and a separate proposal.

- Require at least 16 logical CPUs, 20 GiB available to Docker, 50 GiB of free disk and cgroup v2.
  Without cgroup v2, the current tools cannot read the throttling counters.
- Prefer native Linux. Docker Desktop is acceptable for comparing modes, but its virtual CPUs are not
  tied to physical cores. Record it as a limit of the absolute numbers.
- Pin image digests, toolchains, allocator, and Bun, Node.js and PostgreSQL versions. Use release
  builds. Keep `fsync`, `synchronous_commit` and `full_page_writes` on, and publish the PostgreSQL
  settings.
- Use one private Docker network, a fixed power profile and no swap. Record CPU frequency and
  temperature when the platform exposes them.

### 4. What counts as a request

One request is one start plus delivery of its correct terminal result to the client. In M1–M4, M7 and
M8 the generator calls a minimal HTTP endpoint in the application, and the endpoint calls the SDK.
In M5, M6 and M9 the generator uses a remote session. Measure each endpoint alone with a constant
answer, and publish that ceiling beside the results. Do not subtract it.

Use two configurations:

- **Tuned:** one documented configuration per state type, chosen during the rehearsal and then frozen.
  It raises client-side limits such as the HTTP rate per destination. It applies to every cell.
- **Default:** what a user gets without tuning. Run it on F4 for the eight modes that include F4, and
  on F8 for M6.

Opt-in features, such as the inline chain, stay at their default in both. Record them as possible
improvements if evidence supports it.

### 5. Method

Every cell reports two numbers:

- **Maximum sustainable rate.** The highest offered rate where at least 95% of requests succeed, p99
  engine overhead stays below 200 ms, the Host returns no errors, client rejections stay below 1%,
  CPU throttling affects at most 5% of periods, and pending work does not grow. Engine overhead is
  total latency minus the critical external path, or minus the timer in F9.
- **Peak at saturation.** The highest rate of correct results when the offered load is 1.5 and 2 times
  the sustainable rate. Always publish it with its error rate and latency. It is not a rate to operate at.

Each test is one mode, one flow and one configuration. **A test takes at most 10 minutes**, from
container start to final checks. Only image builds are outside this limit:

| Phase | Limit | Work |
| --- | ---: | --- |
| Prepare | 60 s | Start clean containers and an empty database, register the workflow, warm up |
| Search | 200 s | Up to 10 steps of 20 seconds |
| Confirm | 120 s | Three windows of 40 seconds at the maximum found |
| Saturate | 60 s | 30 seconds at 1.5 times that rate and 30 seconds at 2 times |
| Drain and check | 60 s | Stop the load, empty the queue and verify every result |
| Reserve | 100 s | Slow starts, or one lower rate if the confirmation fails |

1. The first search step keeps a fixed number of requests active to estimate the peak. Use the next
   steps to bisect below that estimate until the interval is below 10%. Allow fractional rates for
   durable modes and rates above 10,000/s for F1.
2. Report the median and range of the three confirmation windows. If they fail, confirm once at the
   next lower rate that passed, with two windows from the reserve.
3. With fewer than 1,000 completed requests in the confirmation, apply the 200 ms limit to p95 and mark
   p99 as not conclusive. With fewer than 100, mark the whole result as indicative.
4. If no rate meets the conditions, report "no sustainable rate found" and the peak.
5. At 10 minutes the runner stops the test. It reports the best confirmed rate as "at least", or no
   result if none was confirmed. It never extends a test.

Send requests on a fixed schedule that does not wait for earlier responses, except in the first search
step. Measure latency from the scheduled time, so that a slow system cannot hide its own delay.
Randomise the order of the tests with a recorded seed. Repeat M1 with F2 at the start, every 12 tests
and at the end. If its saturation peak moves more than 5% from the first value, stop and repeat the
tests since the last valid check.

A result is valid only when the generator and fixture stay below 70% CPU, the generator misses no
scheduled request, and its p99 schedule delay is below 5 ms. Otherwise report the value as "at least".

The matrix has 62 tests: 53 tuned and 9 default. They take at most 10 hours and 20 minutes, plus about
one hour for the control tests. The runner can stop between tests and resume with the completed ones.

Short tests have a cost. They find the maximum within about 10% and do not show memory growth or slow
degradation over hours. Call the result a short-term maximum. Long endurance runs are not part of this
baseline; the existing soak profile of `run_stress.py` covers them separately.

### 6. Data to record

For each step, record offered, accepted, completed, correct, failed, timed out and rejected requests,
plus latency at p50, p95 and p99. Record CPU seconds per request and peak memory for each role. For
PostgreSQL add transactions, statements, WAL bytes, lock waits and pool waits per request. Check that
every accepted request reaches exactly one terminal state with the expected output.

Name the resource that stopped each cell: Host CPU, one saturated thread, memory, a lock, PostgreSQL
CPU or disk, the connector limit, a configured limit, or the client. Support it with a measurement.
Write "unknown" when the data does not identify it. Take profiles in separate runs.

### 7. Possible improvements

Record opportunities in this table while the evidence is fresh. Do not implement them, open a change
or repeat a cell with a fix. An owner can later turn a row into its own RFC.

| Cells | Limiting resource and evidence | Possible change | Estimated upper bound | Confidence | Owner |
| --- | --- | --- | --- | --- | --- |
| To be completed by the campaign | | | | | |

Calculate the upper bound from the measured share of the limiting resource, and state the assumption.
A correctness failure is not an improvement. Report it as a defect, and stop the affected cells.

### 8. Result

Add an implementation record to this RFC with the machine, commit, configurations and four tables:
sustainable rate by mode and flow, saturation peak, cost per request, and possible improvements.
Keep raw reports outside Git, as the [benchmark guide](../../apps/benchmarks/README.md) requires, and
record their digests. State the limiting resource beside every rate.

Do not publish one number as "the RPS of Flektor". Each figure belongs to a mode, a flow, a
configuration and this simulated hardware.

## Acceptance criteria

- No test exceeds 10 minutes, including preparation and final checks.
- All 62 tests have a valid result, an "at least" value, or a documented reason for its absence.
- All cells use the same commit, machine, resource budget and workflow digests.
- Generator and fixture checks pass, and the peak of the repeated control test stays within 5%.
- Every accepted request is accounted for, with no duplicate or missing terminal state.
- Each cell names its limiting resource, or states that it is unknown.
- Another person can repeat one cell from the recorded command, and both maximums differ by at most 10%.
- The campaign changes no product code, defaults or performance gates.

## Scope and rollback

The harness is benchmark tooling and can be prepared before the final run. Keep it local, outside
pull request CI. Do not add product options for it. Kafka, Redis, plugins, other connectors, network
faults, endurance and hardware scaling are outside this baseline. Rollback removes the harness and leaves the
product unchanged.

## Verification and handoff

Test the search, time limit, validity rules and resume behavior with simulated results, including a cell without a
sustainable rate. Run `bash ./scripts/check.sh fast <package>`, `bash ./scripts/check.sh scripts` and
the affected TypeScript checks. Check this document with `bash ./scripts/check.sh docs`. Follow the
[repository instructions](../../AGENTS.md) and [experiment protocol](RFC-PERF-second-round.md#common-experiment-protocol).
Three short windows are enough for a baseline; a later change still needs the five pairs of that
protocol. Record the revision, commands, results and open risks here.
[Series index](RFC-product-roadmap.md) · Source review `3d7e6f9`.
