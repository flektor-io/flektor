# TEST-01: Recorded cluster evidence

**Outcome:** Implemented.

**Context:** Feature 28 says the local slice does not demonstrate a complete distributed deployment. The repository already has a multi-host harness: 23 tests that kill and restart Hosts, restart PostgreSQL, Kafka, and Redis, and skew a clock against a membership lease. Three of those tests are #[ignore] campaigns that need manual configuration: a capacity comparison of single and multi-host curves, an open-load capacity matrix, and a multi-hour soak that recovers workers and dependencies.

**Decision:** complete (2026-12-11; evidence recorded, including failures and limits). The containerized Linux aarch64 run executed 23 tests: 17 passed, three failed, and three campaigns were ignored. The three failures are recorded by test name in the TEST-01 session. Each ignored campaign ran once: the single/multi-host comparison wrote its report but failed because timer node claims were reclaimed; the one-second open-load smoke passed while reporting insufficient latency samples; and the 121-second soak passed with Host, PostgreSQL, and Kafka restart faults. Feature 28 now states these limits without making a capacity claim. The test package build and documentation checks passed. The execution ran in a Linux container on…

**Evidence:** **A single run is not a distribution.** Label results as one run on named hardware and do not derive percentiles from it. **Container availability.** The harness needs a container runtime. Record the blocker if absent, as other RFCs do for tooling failures. **Soak flakiness.** Record a failed soak with its cause. A failure is a finding for the owning RFC, not a reason to shorten the run until it passes.

**Consequences:** No product, contract, or persisted-state change. The only runtime cost is the time to run the campaigns once, outside the ordinary suite.

**Source:** [`docs/RFC/RFC-TEST-01-cluster-evidence-record.md`](../../RFC/RFC-TEST-01-cluster-evidence-record.md). **Related commit:** ["bfce13506eb3"](https://github.com/flektor-io/flektor/commit/bfce13506eb3fe99ca5de9aca30339168b189169).
