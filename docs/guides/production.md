# Production deployment guide

This guide covers Flektor 0.1.0's stateless and PostgreSQL durable profiles. It documents deployment
requirements and operational boundaries; it does not make an availability, backup, restore, or
exactly-once external-effect guarantee. Flektor 0.1.0 also publishes no throughput, latency, or
deployment-capacity guarantee. Runtime limits are safety ceilings; the static capacity estimator
does not measure a deployment. PostgreSQL topology and recovery procedures remain the operator's
responsibility.

## Choose an execution profile

See the [execution profile matrix](../operations/execution-profiles.md) for managed Hosts,
durability, worker placement, isolation, and result routing.

## Checklist

- Choose the local in-memory Host or the PostgreSQL durable profile using the requirements below.
- Review [connector and SDK availability](../reference/status.md) before relying on an optional capability.
- Set retention, redaction, and access policies using [data handling](../operations/data-handling.md).
- Use the [debugging guide](debug-a-stuck-workflow.md) for stalled executions and
  [runbooks](../operations/runbooks.md) and [alerts](../operations/alerts.yml) during incidents.

## Stateless deployment checklist

- [ ] Require an authenticator for every non-loopback engine listener. Keep unauthenticated
  listeners loopback-only.
- [ ] Terminate TLS at a trusted external component before traffic reaches a non-loopback engine
  or capability listener. The Flektor gRPC servers do not terminate TLS themselves.
- [ ] Review the configured message, body, concurrency, stream, and execution limits against the
  workload, and keep caller budgets within those limits.
- [ ] Gate traffic on successful startup and dependency health checks. Verify the probe behavior
  supplied by the deployment environment rather than treating process existence as readiness.
- [ ] Configure deployment alerts for listener failures, authentication failures, limit rejections,
  and unhealthy dependencies using the monitoring system available in the deployment.
- [ ] Review [data handling](../operations/data-handling.md) for stateless storage, retention, redaction, and
  purge behavior before selecting the data sent through workflows.

## PostgreSQL durable deployment checklist

To run the Host as a separate process instead of inside an application, see the source-only
[server profile](../features/21-configuration-and-deployment.md#server-profile).

- [ ] Use PostgreSQL 16 or later for the `durable-production` profile.
- [ ] Apply the forward-only, checksummed schema migrations explicitly before starting a Host:

  ```sh
  flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL
  flektorctl storage status postgres --connection-ref env:FLEKTOR_DATABASE_URL
  ```

- [ ] Select the same [schema base and modules](../../hosting/postgres.md#schema-modules) for the
  migration and for every Host. Use the `minimal` base only for a single process.
- [ ] With the `promises` module, keep the promise escrow key in the secret store and give every Host the
  same one. A Host with another key cannot resume the workflows that wait for a callback.
- [ ] Configure a secret resolver for the connection reference. Keep the DSN out of command-line
  arguments, logs, and checked-in configuration.
- [ ] Keep PostgreSQL TLS certificate and hostname verification enabled. `synchronous_commit` is
  on by default; weakening it changes commit durability after server or operating-system failure.
- [ ] Test backups, restore, and failover using the database operator's procedure. Flektor readiness
  checks the existing schema, checksums, required privileges, server capabilities, and the restore
  reconciliation barrier; it does not create the schema or provide database high availability.
- [ ] Configure connector idempotency or reconciliation for external effects. A durable workflow
  does not turn an external provider call into an exactly-once effect.

PostgreSQL is Flektor 0.1.0's only durable execution backend. See
[Persistence and storage](../features/15-persistence-and-storage.md) for the durable authority,
retention and recovery boundaries, and [Host configuration](../features/21-configuration-and-deployment.md)
for the versioned options, defaults and limits.

See [Security](../features/23-security.md) for listener authentication, TLS boundaries, and
transport limits. The stateless checklist remains applicable to network-facing Hosts and
deployments that do not select PostgreSQL durability.

## Configure a managed Host

Enable the Rust SDK's `postgres` feature to include its PostgreSQL adapter and migration API.
See the [Rust SDK guide](../../sdk/rust/src/README.md) for Host composition.

In TypeScript, pass the PostgreSQL profile to the managed Host:

```typescript
const app = await Flektor.create({
  scope: { organization: 'acme', project: 'quickstart', environment: 'production' },
  durability: {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema: 'flektor',
  },
});
```

Set `FLEKTOR_DATABASE_URL` in the runtime environment. To stage a native runtime archive during a
container build, run `npx flektor runtime prepare --output ./flektor-runtime` and point
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` to that directory. See the
[TypeScript service deployment example](../../examples/deployment/typescript-service/README.md).
