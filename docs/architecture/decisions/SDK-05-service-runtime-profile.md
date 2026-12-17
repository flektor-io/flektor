# SDK-05: Service runtime profile for embedded services

**Outcome:** Implemented.

**Context:** SDK-05 adds a logical service profile with HTTP, data validation, decision tables, decimal formulas, and OTLP export enabled in process. SDK-11 later supersedes per-profile artifact packaging with one universal archive per target; dynamic checks keep these capabilities unavailable to the selected runtime and testing profiles.

**Decision:** Implementation complete with target miss recorded (2026-12-06). WPs 1–7 are implemented; the service-profile E2E passes 11 tests and 23 assertions on clean source commit 37f835e478139b208a048a48c1aae263f9543d3b. The 1,800-second pre-release run is complete but fails all three sustained gates: last-half RSS range is 51.93% (limit 10%), third-window successful throughput falls to 76.50% (minimum 95%), and the generator offers 19.695/s against 25/s. The service profile is not release-ready. Universal-target size evidence and exact-SHA artifact validation remain pending; runtime-memory follow-up stays with PERF-15 WP8.

**Evidence:** WP7 changes the allocator of the Linux service artifacts only; it changes no API or contract. It lowers CPU per execution and can raise peak RSS. The completed candidate sustained run failed to bound RSS or maintain throughput, so the service profile is not release-ready. PERF-15 WP8 owns the retained-memory follow-up; the clean pre-release gate and six-target release evidence remain pending.

**Consequences:** This adds a new profile value, a new CLI flag, and new optional Host options. The runtime profile retains its allocator and feature selection; the authorized cache fingerprint migration affects packages that embed that descriptor. The service artifact is larger; the exact size is recorded in WP5. In-process providers remove the sidecar hop measured by PERF-10. WP7 changes the allocator of the Linux service artifacts only; it changes no API or contract. It lowers CPU…

**Source:** [`docs/RFC/RFC-SDK-05-service-runtime-profile.md`](../../RFC/RFC-SDK-05-service-runtime-profile.md). **Related commit:** ["37f835e47813"](https://github.com/flektor-io/flektor/commit/37f835e478139b208a048a48c1aae263f9543d3b).
