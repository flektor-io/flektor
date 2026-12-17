# Measurement: PERF-20 validation, compact cells at 50/s and 100/s

- Candidate: `803d7919` (clean). Baseline: `dbb7eebd`, the parent of the PERF-20 split layout
  (`4e00e39a`). 104 commits separate them, 33 of them under `engine`, `hosting/src`,
  `infrastructure`, or the benchmark sources, so the comparison covers the head against the
  pre-PERF-20 tree, not the split layout alone.
- Machine: Apple M5 Pro, 48 GiB; Docker Desktop VM; cell limit 4 vCPU and 8 GiB; rustc 1.95.0 in
  the image (`rust:1.95.0-slim-bookworm`), release, features `decision-workflow,alloc-jemalloc`.
- Lane: `decision_load_compact`, 50 nodes, 10 KiB responses, 2 client threads, destination
  concurrency 64 and RPS 0 (the PERF-21 stress settings), clients twice the rate, 30 s warmup, 120 s
  measurement. Cells are 120 s, not the 600 s of the original PERF-12 cells, to keep the campaign short.
- Order: A1, B1, A2, B2 at 50/s, then A and B at 100/s. A is the baseline image and B the candidate.
  The host load average was 4 to 14 around the cells and is in the run directory.

## Results

| Cell | Image | Offered/s | Successes | Errors | Overhead p50 / p95 / p99 ms | CPU s per success |
| --- | --- | ---: | ---: | --- | --- | ---: |
| A1 | baseline | 50.0 | 6,000 | 0 | 17.0 / 23.8 / 26.5 | 0.0298 |
| B1 | candidate | 50.0 | 6,000 | 0 | 14.5 / 20.8 / 22.9 | 0.0214 |
| A2 | baseline | 50.0 | 6,000 | 0 | 16.2 / 22.4 / 24.5 | 0.0263 |
| B2 | candidate | 50.0 | 6,000 | 0 | 14.4 / 20.8 / 23.0 | 0.0212 |
| A | baseline | 81.4 (rate limited) | 9,340 | 1 `EXECUTION_CONFLICT` | 2,360 / 2,456 / 2,498 | 0.0468 |
| B | candidate | 100.0 | 11,219 | 1 `DEPENDENCY_SATURATED` | 1,880 / 2,137 / 2,300 | 0.0239 |

A first attempt with the default single-origin destination limit gave `DEPENDENCY_SATURATED` on
about 85% of calls in all six cells, so it measured the destination and not tenant state. Those
cells are kept in the run directory and are not used.

## Reading

- **No `EXECUTION_CONFLICT` at 100/s on the candidate.** The one error in cell B is a destination
  saturation. The baseline cell had one `EXECUTION_CONFLICT` and could only offer 81 per second
  because its generator was rate limited (`generatorRateLimited: true`). This is the RFC's gate, met
  in one 120 s cell.
- **At 50/s the candidate is not slower.** p99 is 22.9 and 23.0 ms against 26.5 and 24.5 ms, and CPU
  per success is 0.0214 and 0.0212 against 0.0298 and 0.0263. The gate asked for results within the
  repetition spread; the candidate is better than that, but the cause is not isolated to PERF-20
  because 33 other source commits are in the span (PERF-14 allocation work and PERF-22 among them).
- Both 100/s cells are CPU-bound overload cells (overhead p99 above 2 s), so they say nothing about
  capacity.

## Limits

- One 100/s cell per image and two 50/s cells per image, 120 s each; the repetition spread is
  two samples.
- The candidate and baseline differ by 104 commits; attribution to the split layout is not claimed.
- No quota was configured, so the shared admission key path was not exercised.
