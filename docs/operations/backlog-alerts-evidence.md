# Backlog alert evidence

Evidence for the reference backlog rules in [`alerts.yml`](alerts.yml). The operator steps are in
[Durable backlog alerts](runbooks.md#durable-backlog-alerts).

## Observed series by profile

| Signal | PostgreSQL-only | Injected `QueueObservationPort` |
| --- | --- | --- |
| `flektor_durable_outbox_pending`, `flektor_durable_outbox_oldest_age_seconds` (`outbox` label) | absent | one series per installed outbox; `0` when empty |
| `flektor_queue_delayed_oldest_age_seconds` | absent | `0` when empty; absent if the observer cannot measure the age |
| `flektor_host_backlog_warn_threshold_seconds` | absent | the engine `limits.backlogWarnAfterMs` in seconds |
| `flektor_host_backlog_pressure` | absent | the admission decision, `0` or `1` |
| `flektor_durable_backlog_observation_failures_total` | absent | counts failed observations |
| Readiness backlog reasons | none | `backlog_warning`, `admission_paused` |

## Reproduce

```sh
FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres backlog
(cd docs/operations && promtool check rules alerts.yml && promtool test rules alerts.test.yml)
```

The PostgreSQL tests need Docker. They hold a leased flow-control release obligation, with no
runtime events pending, and move its creation time across the thresholds. They check the exported
series, the readiness reasons and whether a new start is admitted. `promtool` checks the alert
transitions with a one-minute evaluation interval; CI does not run it.

| Case | PostgreSQL test | Rule test result |
| --- | --- | --- |
| PostgreSQL-only, obligation 1,805 s old | no series, ready, start admitted | only `FlektorBacklogUnobserved`, after 10 m |
| Healthy empty queue | zeros | nothing fires |
| 290 s, default thresholds | ready, admitted | nothing fires |
| 305 s | `backlog_warning`, admitted | warning after 1 m |
| 1,805 s | `admission_paused`, rejected | pause and warning |
| Draining at 900 s | `backlog_warning`, still rejected | pause stays firing |
| Drained | ready, admitted | alerts resolve |
| Custom 60 s / 120 s | warns at 65 s, pauses at 125 s | warning follows the exported 60 s |
| Delayed job 1,805 s, no outbox pending | `admission_paused`, rejected | delayed-job rule fires |
| Observer unavailable | failure counter rises, gauges keep their values | observation-failing rule |

Verified with Prometheus 3.5.0 `promtool` and the PostgreSQL image used by the test fixtures.

## Open gap: no PostgreSQL observer

`PostgresJobOutbox::durable_backlog_stats` reads the outbox ages, but no PostgreSQL type implements
`QueueObservationPort` and no PostgreSQL composition installs one. Installing an observer would also
turn on admission pauses for that profile, which changes admission behavior. It is left to a separate
adapter decision, which has to cover:

- whether the PostgreSQL profile installs the observer by default or by opt-in;
- the `internal-jobs` queue states, including the delayed-job age the fallback uses;
- what a Host without a worker reports, because observations run in the worker sweep.

Kafka was not exercised.
