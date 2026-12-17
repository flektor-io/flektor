# Measurement: PERF-14 run-to-run noise of allocation counts

**Status:** Diagnostic, prerequisite evidence only. No gate, baseline file or harness crate exists.
This record analyses the counting-allocator runs of the
[WP12 allocated-bytes record](2026-12-06-perf-12-wp12-allocated-bytes.md) to answer one question
from the PERF-14 risk list: are allocation counts per execution stable enough to gate on?

## Source and environment

The data are the eight runs of that record: lane `decision_stages`, seed 39, 10,240-byte responses,
external latency 1 ms, 5 warmup and 50 measured executions per cell, native
`aarch64-apple-darwin`, release profile with `alloc-count`, two rounds per cell, two revisions
(with and without the transition-base drop). Each figure is the mean over the 50 measured
executions of one run. Nothing was re-run for this record.

## Run-to-run difference at one revision

| Nodes | Revision | Blocks, difference between rounds | Bytes, difference between rounds |
|---:|---|---:|---:|
| 40 | without the change | 0.04% | 0.28% |
| 40 | with the change | 0.10% | 0.07% |
| 120 | without the change | 0.67% | 0.42% |
| 120 | with the change | 0.52% | 0.27% |

The largest difference is 0.67%. The PERF-14 default tolerance of 10% is therefore about fifteen
times the observed noise of this lane. A gate could use a tighter tolerance than 10%, but the data
here support no value below roughly 2%, because two rounds cannot bound the tail.

## Growth between 40 and 120 nodes

The exponent is `ln(count ratio) / ln(3)` for a threefold node count.

| Revision | Blocks exponent | Bytes exponent |
|---|---:|---:|
| without the change | 1.56 | 1.50 |
| with the change | 1.53 | 1.47 |

Both revisions grow super-linearly in nodes. The transition-base drop lowers the exponent by about
0.03, which is small against the 0.5 distance from linear and is visible only because the noise is
low. A slope gate would catch a regression of that size only with a tolerance below 0.03; a
tolerance of 0.1 would not.

## Limits

- Two rounds, one seed, one machine and one lane. The count of two rounds does not bound rare
  outliers.
- The RFC asks for 10, 40 and 160 nodes; the measured sizes are 40 and 120. The exponent comes from
  two points.
- The figures are means over 50 executions, not counts for a single execution. Whether one
  execution is deterministic after a warmup was not measured.
- The baseline binary differs from the candidate by one source file, so the exponent difference is
  not an independent regression test.

## Consequence for PERF-14

The noise risk the RFC lists ("noisy counts from lazy statics") is not observed in the sequential
lane at the sizes measured. WP1 (a harness crate), WP2 (`scripts/config/perf-gates.json` and
baselines) and WP3 (CI wiring) are not started. WP3 adds a pull-request job, which conflicts with
the standing preference for local `check.sh` suites over new CI jobs, so it needs an owner
decision.
