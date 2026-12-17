# SDK-06: Reference container deployment for embedded services

**Outcome:** Implemented.

**Context:** A team adopting the embedded TypeScript SDK on Kubernetes needs more than prose: a working image, manifests, startup and shutdown behavior that survive rolling updates, and probes that reflect Host readiness. This RFC adds a reference Node service that embeds Flektor with the service profile in process isolation, a multi-stage Dockerfile, Kubernetes manifests, and a CI smoke test that builds the image, runs it with no network egress for runtime assets, and checks graceful shutdown.

**Decision:** Implementation complete 2026-12-06 (WPs 1–5). Focused service and SDK tests pass. The exact-SHA Docker smoke on x86-64 and ARM64 remains pending CI, so container release evidence is not claimed.

**Evidence:** WPs 1–5 are implemented under examples/deployment/typescript-service. The service uses the built-in Node HTTP module, waits for Host startup and batch workflow registration before readiness, stops admitting runs on SIGTERM, drains active requests for up to ten seconds, and closes the Host with a five-second deadline. SDK-11 supersedes the staged-download behavior: the installed SDK tarball contains the target archive, and an explicit staging directory remains an optional override that fails closed when selected. The first local Host start verifies and extracts the embedded archive into the writable cache without a runtime network request. The Kubernetes manifest uses PERF-10's 2-vCPU/4-GiB request and…

**Consequences:** Example and CI only, unless WP3 finds an SDK shutdown defect; any such fix is behavior-preserving for callers that do not use the drain.

**Source:** [`docs/RFC/RFC-SDK-06-reference-container-deployment.md`](../../RFC/RFC-SDK-06-reference-container-deployment.md). **Related commit:** ["dee29610b693"](https://github.com/flektor-io/flektor/commit/dee29610b6935f590f6e91f407793ba8fbbdfd95).
