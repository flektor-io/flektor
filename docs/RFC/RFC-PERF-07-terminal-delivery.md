# RFC PERF-07 · Avoid repeated terminal resolution and retention scans

**Implemented and measured · Embedded Host**

## Branches to measure

[Start dispatch](../../hosting/src/embedded_host/control/execution.rs) activates a reservation
and starts a monitor for an in-memory Host, a collected result or an activated reservation.
[Monitor setup](../../hosting/src/embedded_host.rs) at lines 1905–1923 enables retention for
in-memory execution when full in-memory history is disabled. [TerminalResultMonitor::run](../../hosting/src/embedded_host/terminal_monitor.rs)
loads the terminal view, releases the admission lease, registers retention when configured,
builds a response, performs optional audit, completes the reservation and then handles cleanup.
The signal path still has a fallback timer. A long-lived monitor waiting for expiry and a
caller waiting for a result have different lifetimes.

## A. Resolve audited output once

For succeeded, completed and short-circuited responses, `terminal_response_with_trace`
calls [terminal_output](../../hosting/src/host/product/mod.rs) and serializes ordinary JSON.
If the audit connector exists, `execution_output_digest` calls the resolver again and
serializes canonical JSON. The graph branch resolves with variables. Extension and circuit
branches can clone stored objects. The extra work depends on output shape and resolver cost.
There is no second audit resolution on the connector-free path.

Share a single fallible resolution across these two consumers for eligible statuses.
Preserve both encodings. Hashing response bytes would change the audit contract. Keep the
current digest attempt for other statuses even when the result is an error envelope.
Avoid retaining the resolved object across the audit await. Preserve trace ID policy,
invalid-response errors and withholding output on audit failure. Do not skip response
construction based on a racy observation of waiter count.

Test graph variables, extension output, short circuit, compensation, malformed output,
missing reservation and failing audit. Compare response bytes and audit digest independently.
Require one resolver call per audited success and unchanged unaudited cost. Measure output
sizes separately from trace sizes.

## B. Index bounded retention

[TerminalRetention](../../hosting/src/embedded_host/terminal_retention.rs) holds a mutex
around a deque. Every retain scans all R entries for expiry and replacement before FIFO
eviction. Expiry searches by key and generation and can remove from the middle. Filling
a capacity of R with distinct unexpired entries examines R(R−1)/2 prior entries. Once
full, each replacement still examines R entries. At fixed small capacity this is bounded.

Compare the deque with a key-to-generation lookup, admission order by generation and a
deadline index ordered by expiry and generation. Remove superseded entries from all indexes
immediately to bound memory under repeated renewal. For e expired entries target
O((1+e) log(R+1)) maintenance. Preserve the current admission order of returned expired
keys even for unequal durations, for example by ordering the expired subset by generation.
Never assume timestamp order equals lock acquisition order. Preserve minimum capacity one,
expired-before-replacement handling, token cancellation and stale generation rejection.

Benchmark capacities 1, 64, 1024 and 8192 under renewal, bursts and simultaneous expiry.
Record mutex wait and hold time, live leases, index bytes and time to reservation completion.
Compare exact eviction vectors and expiry decisions against deque traces with a controlled
clock. Keep the deque if deployed capacities cannot amortize the extra indexes. Roll out A
and B separately. [Cleanup work](RFC-PERF-08-cleanup.md) needs its own measurements.

## Findings

### Terminal signals were disabled for started runtimes

The embedded Host registered its terminal callback only while the runtime was still `Built`. The SDK
server, the loopback service, and the engine Host start the runtime first, so registration failed,
the error was discarded, and every in-memory monitor fell back to polling every 10 ms. Each poll
built a read handle and copied the execution view under the entry lock that commits use.

The callback is now a write-once slot that the runtime reads on delivery, so registration order does
not matter. Control actions already notified the monitor, and the one-second fallback is unchanged.

B39 against the preceding commit. Sequential values average three runs before and two after, with 25
samples each; concurrent values are three alternating 30-second runs with 160 nodes and 64 clients.

| Workload | p50 end to end | Process CPU per execution |
| --- | ---: | ---: |
| Sequential, 40 nodes | 81.2 ms → 73.7 ms (−9.3 %) | 80.5 ms → 74.6 ms (−7.4 %) |
| Sequential, 80 nodes | 156.9 ms → 147.0 ms (−6.3 %) | 173.2 ms → 164.1 ms (−5.3 %) |
| Sequential, 160 nodes | 323.5 ms → 315.1 ms (−2.6 %) | 358.5 ms → 342.3 ms (−4.5 %) |
| Sequential, 320 nodes | 633.0 ms → 621.1 ms (−1.9 %) | 801.3 ms → 788.3 ms (−1.6 %) |
| 64 clients, 160 nodes | 10.3 s → 10.2 s (−1 %) | 927 ms → 861 ms (−7 %) |

Concurrent throughput rises from 6.12 to 6.20 executions per second (+1 %). Allocated bytes do not
change measurably in the sequential lane.

The public Host `stateless_load` lane shows the effect on short executions: 10 nodes, 1 KiB per node,
8 seconds, three runs per version, against the commit before the fix.

| Clients | Throughput per second | p50 | p99 |
| ---: | ---: | ---: | ---: |
| 1 | 74 → 281 (3.8 times) | 12.2 ms → 2.4 ms | 13.9 ms → 2.6 ms |
| 4 | 294 → 973 (3.3 times) | 12.5 ms → 3.4 ms | 13.8 ms → 3.9 ms |
| 16 | 1,089 → 1,008 (−7 %) | 12.7 ms → 15.2 ms | 24.8 ms → 16.2 ms |

Every version reaches a ceiling near 1,000 executions per second in this lane. The polling delay used
to space out requests; without it, four clients already approach the ceiling, and 16 clients queue
behind it. The cause of the ceiling is open. Separately, 60 % of requests fail with 256 clients and
about 90 % with 512, before and after this change.

A leftover profiling process used about half of one of the 18 cores during the B39 runs above. It
affected both versions of each pair; the runs in this section followed its removal.

## Implementation record

For audited success, completion and short-circuit responses, the monitor now resolves terminal
output once, serializes the response bytes from it, computes the canonical audit digest from
the same map, and drops the map before awaiting the audit connector. Error and other terminal
statuses retain the existing digest attempt. The no-audit response path does not pay for
canonical digest serialization.

`cargo test --locked -p flektor-host --features protocol,testing --lib
audited_terminal_response_reuses_output_without_changing_its_digest -- --nocapture` passed,
1 test. The test compares response JSON and digest against the prior independent-resolution
helpers. Part B's retention store now keeps indexes by generation, key and expiry. The retained key is shared
between the generation and key indexes so the index does not duplicate its string storage.
Retain removes expired
generations from the deadline index, sorts that expired subset by admission generation before
returning keys, removes a renewal in O(log R), and evicts the earliest live generation at
capacity. Expiry lookup verifies key, generation and deadline through the indexes.

`cargo test --locked -p flektor-host --features protocol,testing --lib terminal_retention::tests
-- --nocapture` passed, 5 tests covering expiry, replacement, stale leases, admission-order
eviction and capacity. `indexes_match_a_full_scan_on_random_schedules` also compares every lease,
eviction list, and expiry decision with the previous scan over 200 random schedules.

### Measurements

Linux x86_64 container on Windows 11, rustc 1.100.1, Release without LTO.

`measure_audited_responses_with_and_without_a_second_resolution` builds the response of a succeeded
graph and its audit digest, 101 alternating samples. Median of three runs:

| Output | Two resolutions | One resolution | Change |
| ---: | ---: | ---: | ---: |
| 0.5 KB | 19.8 µs | 14.0 µs | −29 % |
| 47 KB | 2.25 ms | 1.46 ms | −35 % |
| 998 KB | 56.4 ms | 35.5 ms | −37 % |

The digest reads the map that the response already resolved, so an audited success resolves its
output once. Responses without an audit connector do not change.

`measure_retention_against_a_full_scan` runs 4,096 operations on a full store, median of 10
alternating rounds. "Expiry" expires the whole store on the first operation. Microseconds per
operation:

| Capacity | Distinct keys | Renewed keys | Expiry |
| ---: | ---: | ---: | ---: |
| 1 | 0.11 → 0.37 | 0.09 → 0.27 | 0.11 → 0.37 |
| 64 | 0.54 → 0.59 | 0.94 → 0.51 | 0.55 → 0.59 |
| 1,024 | 7.4 → 0.80 | 14.6 → 0.70 | 6.8 → 0.89 |
| 8,192 | 60.9 → 1.0 | 133.7 → 0.86 | 15.6 → 1.5 |

The indexes cost 0.3 µs more with a capacity of one and are 7 to 21 times faster from 1,024 entries.
The memory of the indexes was not measured.
