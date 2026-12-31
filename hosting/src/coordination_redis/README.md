# Redis control provider

The `coordination-redis` feature of `flektor-host` is the opt-in provider for distributed flow control, the
Host-internal cache and cache controls, and circuit-breaker state. It implements the neutral ports
owned by `engine/ports`; workflow policy, execution journal, receipts, locks, and fencing remain
owned by their existing layers.

Enable the SDK `redis` feature and select the `coordination` section of the Host options to use the provider. The default SDK and stateless profile do not
open Redis connections. Durable-production composition must register a `RedisControlPlane` as a
`ResourceLifecycle` resource so readiness can verify connectivity, the minimum Redis version, and
the loaded script hashes before dependent starts are admitted.

`RedisOptions` accepts `redis://` for local development and `rediss://` for TLS. Production mode
requires `rediss://` and a password secret handle. Concurrent Redis commands are bounded to 1–256
in-flight operations (16 by default), connection timeout to 1 ms–60 s (3 s by default), and
command timeout to 1 ms–30 s (2 s by default). Inline URL credentials and query parameters are rejected. Secret bytes are held in
zeroizing buffers while the connection is created.

The provider requires Redis 7.0 or newer and uses versioned, hashed keys with explicit TTLs. Lua
scripts keep each scoped mutation atomic. Workflow circuit-breaker state uses one Redis Cluster hash
tag per breaker and supports standalone Redis and Redis Cluster. Flow-control execution-wide
cleanup uses `SCAN` and currently requires a standalone Redis endpoint; HA and Redis Cluster are
unsupported for that cleanup operation.

Cache values use a versioned length-and-digest envelope and a 16 MiB maximum. TTL must be positive
and no longer than 365 days. Cache invalidation index membership is bounded to 4,096 keys. The
internal cache is separate from the Cache connector's business-I/O provider.

The `flektor:v1` key inventory is `flow_control`, `flow_control_release`, `cache`,
`cache_generation`, `cache_disabled`, `cache_soft_miss`, `cache_index`, `circuit_breaker`, and
`workflow_circuit_breaker`.
Scope and caller-provided keys are hashed before entering Redis keys. Execution-wide release scans
the provider's own `flow_control` prefix and therefore requires a standalone Redis endpoint.
The node-level `RedisCircuitBreakerStore` requires attaching PostgreSQL through
`with_decision_store`; `allow_for_invocation` fails closed with `DurableAuthorityRequired` when no
durable decision store is configured. PostgreSQL commits each fingerprint/result before the
workflow effect, and replay reads that result before querying Redis. The workflow-level
`RedisWorkflowCircuitBreaker` is stateless and does not require PostgreSQL; runtime replay uses its
journaled workflow admission record.

Real-service conformance tests live in `tests/redis_control.rs`; run them with
`FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --features coordination-redis,testing --test redis_control`.
They require Docker and otherwise report an explicit skip. The cross-layer PostgreSQL/Redis
release and replay scenario is `apps/playground/tests/redis_postgres_release.rs`. Unit
evidence is in the owner modules under `src/`.
