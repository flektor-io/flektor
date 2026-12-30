# RFC 0002: Vault secrets

- **Status:** Draft
- **Target:** 0.2.0
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Summary

Resolve `vault:` secret references from HashiCorp Vault or OpenBao in every Host setting that
accepts a secret reference.

## Current state

`infrastructure/secrets/vault` provides `VaultSecretProvider` (a `SecretProvider` and a
`ResourceLifecycle`) and `VaultSecretStore` (a `SecretStorePort`). It supports `Token`, `AppRole`,
and `Kubernetes` authentication, takes its credentials from another `SecretProvider`, fetches values
for each resolution without caching them, and accepts HTTP only for loopback. No application
composes it.

## Responsibilities

The adapter resolves and, through `SecretStorePort`, stores secrets. It reports rotation windows and
health. It does not provision Vault, policies, or roles, and does not persist secret values.

## Configuration

```ts
secrets: {
  backend: 'vault',
  address: 'https://vault.internal:8200',
  mount: 'secret',
  authentication: {
    method: 'kubernetes',
    role: 'flektor-payments',
    mount: 'kubernetes',
    jwt: secretRef('file:sa-token'),
  },
  requestTimeoutMs: 5000,
  refreshBeforeExpiryMs: 30000,
  maxRetries: 2,
}
```

`method` is `token` (`token`), `appRole` (`roleId`, `secretId`, `mount`), or `kubernetes`.
Bootstrap credentials accept only `env:` and `file:` references. Limits are those of
`VaultOptions::validate`.

Reference format, as the adapter parses it: `vault:path#field`, optionally `?version=N`.

## Design

- `CompositeSecretResolver` routes `vault:` to the provider.
- **Synchronous consumers.** S3 resolves its keys for each request through a synchronous trait. The
  resolver keeps the last value in zeroizing memory and a managed task refreshes it before the
  rotation window ends. This is a change to the adapter's "never cached" rule, and it applies only
  inside the resolver. The alternative is to make the consumers asynchronous.
- **Long-lived connections.** PostgreSQL, Redis, and Kafka read their secret when they connect. In
  0.2.0, rotating those requires a rolling restart. Document it.
- `SecretStorePort` is registered as `secret_store` and the provider as `secrets`.

## Failures

Startup fails if authentication or a referenced secret fails. At run time, a failed resolution
returns the existing redacted secret error, and health turns not ready after the authentication
fails. A stale cached value is used only until its rotation window ends.

## Testing

Service tests against Vault and OpenBao for the three methods, token renewal, rotation across
versions, outage, permission denied, and redaction. TypeScript end to end: a PostgreSQL DSN and a
connector secret, both from Vault.

## Acceptance criteria

- `vault:` works in `durability.connection`, every adapter section, connector profiles, and OTLP
  headers.
- No secret value or credential appears in logs, errors, metrics, or debug output.

## Open questions

- Is AWS Secrets Manager needed? It is a new adapter and out of scope.
