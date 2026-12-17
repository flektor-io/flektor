# CONN-00: Redis Cluster support for the cache provider

**Outcome:** Implemented.

**Context:** The Redis cache provider connects to one standalone endpoint through redis::aio::MultiplexedConnection. Feature 18-01 states that it does not support Redis Cluster. Deployments whose Redis is a cluster cannot use the provider, and the only alternative is a host-supplied capability.

**Decision:** Implemented 2026-11-18 (WP1-WP5). The implementation adds opt-in Redis Cluster bindings, bounded cluster connections and retries, per-node egress authorization and address pinning, integration coverage, and configuration documentation. Implementation commit: 238ab56 (feat(cache): add redis cluster support). This commit records the completed status.

**Evidence:** ./scripts/check.sh fast flektor-connector-cache-provider and cargo test -p flektor-connector-cache-provider --features cache-redis with the cluster tests; report the number of tests that ran, since the service-backed tests need a container runtime. ./scripts/check.sh api if a public item changes, and ./scripts/check.sh generated for the assembled feature map. ./scripts/check.sh docs, and the error-message scanner (check_error_messages.py).

**Consequences:** Standalone bindings behave exactly as before. The new field is optional; older SDK versions reject it through deny_unknown_fields, which is the expected additive behavior. Cluster mode adds slot lookup and topology refresh; measure one get and one set against standalone with a PERF-00 session and record the difference without a threshold.

**Source:** [`docs/RFC/RFC-CONN-00-redis-cluster-cache-provider.md`](../../RFC/RFC-CONN-00-redis-cluster-cache-provider.md). **Related commit:** ["238ab56aa41e"](https://github.com/flektor-io/flektor/commit/238ab56aa41ee5aa123cd5d58d0042633d1eaef9).
