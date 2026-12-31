# RFC 0003: Redis coordination

- **Status:** Draft
- **Target:** 0.2.0
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Implementation notes

- The adapter moved from the private `infrastructure/control/redis` crate to the
  `coordination-redis` feature of `flektor-host`, because `flektor-sdk` is published and cannot
  depend on an unpublished crate.
- `for_production` applies when the options select the `durable-production` profile explicitly.
  Every other Host accepts plaintext for loopback only.
- The membership check is implemented as a `flow-control:<backend>` capability of the registration,
  without a migration.
- `tlsCa` is not part of 0.2.0.

## Summary

Let a Host keep flow control, the Host cache, cache controls, and circuit breakers in Redis.

## Current state

`infrastructure/control/redis` provides `RedisControlPlane`, `RedisFlowControlStore`,
`RedisCacheProvider`, `RedisCacheControl`, `RedisCircuitBreakerStore`, and
`RedisWorkflowCircuitBreaker`. Only the playground and the cluster tests compose it. A Host without
it uses a state-backed flow-control store. It is unrelated to the `flektor-cache` connector, which
serves workflow business data.

## Responsibilities

Redis holds coordination data with TTLs. PostgreSQL stays the authority for executions, journal,
flow-control release obligations, and circuit-breaker decisions.

## Configuration

```ts
coordination: {
  backend: 'redis',
  endpoint: 'rediss://redis-payments:6379/0',
  username: 'flektor',
  password: secretRef('vault:redis/payments#password'),
  namespace: 'payments',
  components: ['flowControl', 'cache', 'circuitBreaker', 'workflowCircuitBreaker'],
  poolSize: 16,
  connectTimeoutMs: 3000,
  commandTimeoutMs: 2000,
}
```

`namespace` is required and maps to `RedisOptions::with_scope`, so that two deployments never share
keys by accident. `components` defaults to all. Limits are those of `RedisOptions`. In the
`durable-production` profile the Host calls `for_production`, which requires `rediss://` and a
password reference. Redis 7.0 or later is required.

## Composition

| Component | Port | Note |
| --- | --- | --- |
| `flowControl` | `flow_control` | Replaces the state-backed store |
| `cache` | `cache`, `cache_control` | Also serves node cache policies |
| `circuitBreaker` | `circuit_breaker` | `with_decision_store` with the PostgreSQL storage |
| `workflowCircuitBreaker` | `workflow_circuit_breaker` | Stateless in Redis |

The control plane is registered as a resource, which verifies the connection, version, and scripts.

## Guarantees and limits

- **Standalone only.** Execution-wide flow-control release scans keys, which Redis Cluster does not
  support. `flowControl` with cluster mode is rejected. Cluster mode can be offered later for the
  other components, or the scan can be replaced by a per-execution index.
- **Failover.** Replication is asynchronous, so a failover can lose admissions or breaker counters.
  Document the effect per component and test it.
- **Outage.** Admission fails closed with a typed, retryable error. A cache outage follows the node
  cache policy. Nothing falls back silently to another store.
- **TLS trust.** The adapter uses public root certificates. A private CA needs a new `tlsCa`
  reference.
- **Authentication.** Password only. IAM authentication is not supported.

## Migration

Switching the flow-control store loses the admissions that are in flight. Procedure: stop admitting,
drain active executions that hold flow-control quota, restart every Host of the database with the
same setting. A Host must refuse to start if another live member uses a different flow-control
backend; this needs a new field in engine membership. Rollback follows the same drain.

## Testing

The existing real-service tests, plus TypeScript end to end for each component, failover, outage,
two Hosts sharing quota, mismatched-backend refusal, and drain and rollback.

## Open questions

- Is the membership check needed for 0.2.0, or is a documented procedure enough?
