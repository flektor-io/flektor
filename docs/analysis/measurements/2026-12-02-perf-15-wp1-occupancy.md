# Measurement: PERF-15 WP1 worker-slot occupancy attribution

- Date: 2026-12-02
- Source: base revision `85ee2d86159d2b8de9c5fb386ba0e967762a6f1f`, dirty candidate (`git.dirty=true`)
- Toolchain: rustc 1.97.1, target `aarch64-unknown-linux-gnu`
- Machine: Apple Silicon Docker Desktop, Debian 12, 4 vCPU / 8 GiB cgroup v2
- Workload: 50 sequential B39 executions, 120 nodes, 10-KiB responses, HTTP test provider latency
  fixed at 1 ms
- Raw report: `target/profiling/perf15-wp1/perf15-wp1-occupancy.json`; removed by `cargo clean`
  while reclaiming disk before the final sustained-load campaign. The measurements below are the
  preserved run summary and cannot be recomputed from the raw file.

## Results

| Measurement | Per execution |
| --- | ---: |
| Executor slot held | 1.091 s |
| Executor slot released while awaiting a provider | 1.706 s |
| Total observed slot interval | 2.797 s |
| Slot held share | 39.02% |
| Slot released share | 60.98% |
| End-to-end p50 | 234.263 ms |
| End-to-end p95 | 240.300 ms |
| CPU time | 267.6 ms |
| Admission saturations | 0 |

The held and released durations sum the instrumented execution intervals; the released interval
corresponds to time that a worker executor permit was yielded around an external capability call.
This attribution supports WP2's permit split but is a candidate measurement from a dirty source tree,
not a clean release baseline.
