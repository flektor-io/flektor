# Provider ownership after integration

[0.2.0 guide](../README.md) · 6 rows · source snapshot `3d247510ee7d`

Historical counts cover library tests only. See [composition rules](../contracts/adapter-composition.md) for S3, HTTP, PostgreSQL and custom ports. Use two scopes and check cross-scope isolation in every service case.

| Former package | Tests | Owner | Experiment | Invariant |
| --- | --- | --- | --- | --- |
| audit | 5 | hosting/src/business_audit | retention during active page reads | ordered audit with explicit gaps or intact page |
| control/redis | 4 | hosting/src/coordination_redis | lose shared Redis after admission | no split ownership on reconnect |
| identity/oidc | 11 | hosting/src/identity | rotate issuer keys, then expire token | new key accepted, invalid audience denied |
| queue/kafka | 3 | hosting/src/queue_kafka | rebalance with outstanding credits | committed offset follows durable handoff |
| secrets/vault | 11 | hosting/src/secrets/vault | renew lease and reject expired credentials | no stale secret or sensitive logs |
| telemetry | 6 | infrastructure/telemetry | stall collector during close | bounded drain with loss counters |
