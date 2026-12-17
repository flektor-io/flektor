# Measurement: PERF-21 `faults-durable` at 40 nodes

- Commit: `7e688e03` lineage (image revision `78c54f14`, the worktree head when the image was built, plus the
  uncommitted PERF-25 WP4 resource file, which the image build did not copy yet; the lane does not use it).
- Toolchain: rustc 1.95.0 in the Linux image `flektor-perf10:stress-faults-durable` (4 vCPU), PostgreSQL 16 in a
  second Docker Desktop container, Apple M5 Pro host.
- Features: `decision-workflow,alloc-jemalloc,postgres-state`.
- Command: `run_stress.py run --profiles faults-durable --nodes 40 --rounds 1 --rates-from <manual>`.
- Phase: single run, no baseline comparison.

## Reference rate

`faults-durable` takes 70% of the maximum sustainable rate of the `durable` ramp. That ramp has no sustainable
rate at or above its first step of 5/s (the durable B39 record), and the lowest accepted rate of the driver is
1/s. The run therefore used a **manual reference of 1/s** passed through `--rates-from`, not a ramp result. After
the activation-shard change the native lane sustains about 1.5 executions/s at 10 KiB (the concurrency-limit
record), so 1/s is below the measured ceiling but is not itself a measured sustainable rate.

## Result (600 s window, 1/s offered, 5% injected errors, 5% slow responses of 2 s, restart at 300 s)

| Measure | Value |
| --- | ---: |
| Offered / admitted | 600 / 600 |
| Successes | 432 |
| `NODE_FAILED` (injected HTTP errors, 6 HTTP nodes per execution) | 168 |
| Rejected | 0 |
| Terminal exactly once | 600 |
| Duplicated / missing | 0 / 0 |
| Restart | observed at 300.0 s, down 57 ms, drain 0 ms |

The failure share, 168 of 600 (28%), matches the injected ratio over six HTTP nodes (1 − 0.95⁶ = 26.5%), so every
failure is an injected one. The driver's fault evaluation passed.

## Limits

- The restart is the lane's graceful drain and rebuild, not a crash; the 0 ms drain shows the lane was idle at
  that instant, so in-flight recovery after an abrupt stop is not exercised.
- One run at one rate; no repetition, no comparison with a baseline, and no durable soak or spike profile.
