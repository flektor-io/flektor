# LANG-00: Workflow language extensions

**Outcome:** Implemented.

**Context:** The Graph document expresses sequence, branches, fan-in, subworkflows, bounded dynamic fan-out, and compensation well. Four gaps remain inside its design. Timers are capped at 24 hours, so a wait of days needs a chain of delays. A failure edge can only say on: failed, not which error. A loop over more than one node has no direct form because edge cycles are rejected and repeat is a single-node policy. No per-execution timeout was found. In addition, variable scope inside control…

**Decision:** Implemented 2026-11-22 (WPs 1–7). Timers, failure-filtered edges, bounded `while`, workflow timeouts, common timed-out outcomes, and body-scope guidance are implemented. The updated durable PostgreSQL test verifies a 30-day deadline survives reconnect. Current focused evidence passes 15 tests across eight commands. The many-edge regression benchmark is deferred under the session’s performance scope, with no performance claim. Exact-SHA CI remains pending.

**Evidence:** On macOS ARM64, focused evidence passed: `failure_edges_select_the_first_matching_filter_and_record_the_route` (1); the Runtime `while_` filter (8, including replay, limit, and interval cases); workflow timeout cancellation (1); wait timeout outcome (1); start timeout shortening (1); one-year timer ceiling (1); managed-Host analysis examples (1, run outside the sandbox); and the PostgreSQL timer restart test (1), which persists and recovers a 30-day deadline. Total: 15 tests across eight passing commands. The many-edge benchmark is omitted under session scope. The full suite and contracts previously hit existing guard failures; `proto-breaking` requires Buf 1.73.0, while the available version is 1.72.0. Exact-SHA CI evidence remains pending.

**Consequences:** Extends the authoring schema, readiness model, control-node set, journal record kinds, persisted control state, limits registry, and error catalog. Digests change only for documents using the new fields. Long timers lengthen execution lifetime; coordinate history growth with CAP-00. The many-edge regression benchmark is deferred under session scope, so no performance claim is made.

**Source:** [`docs/RFC/RFC-LANG-00-workflow-language-extensions.md`](../../RFC/RFC-LANG-00-workflow-language-extensions.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
