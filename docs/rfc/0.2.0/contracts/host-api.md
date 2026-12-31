# Host construction and preflight contract

[Decision record](../decisions.md) · [Compatibility table](adapter-composition.md)

13A adds inherent methods on the existing flektor_sdk::host types. In this signature table
Result<T> means Result<T, HostConfigError>. Self is the type in column one. Text means
impl Into<String>. Use SecretRef::new from flektor_contracts::ports. Use the existing
ScopeGrant, Principal and typed scope fields. Do not add required fields to existing literals.

| Owner | Constructor | Return and omitted defaults |
| --- | --- | --- |
| HostDurabilityOptions | postgres(connection: SecretRef) | Self, no schema, standard base, no additional modules or escrow |
| HostCoordinationOptions | redis(endpoint: Text, namespace: Text) | Result<Self>, no credentials, empty components selects all |
| HostJobQueueOptions | kafka(servers: Text, topic: Text, group_id: Text) | Result<Self>, topology and limits omitted |
| HostEventSourceOptions | kafka(name: Text, servers: Text, topic: Text, group_id: Text, scope: HostEventSourceScope) | Result<Self>, binding defaults to name, existing topic |
| HostKafkaTopology | new(partitions: i32, replication_factor: i32, retention_ms: u64) | Result<Self>, require positive values |
| HostKafkaSecurity | tls(ca: Option<SecretRef>), sasl_tls(mechanism: HostKafkaSaslMechanism, username: SecretRef, password: SecretRef, ca: Option<SecretRef>) | Result<Self>, reject plaintext off loopback and in durable-production |
| HostIdentityOptions | new(issuer: Text, jwks_url: Text, callers: Vec<HostCallerOptions>) | Result<Self>, system CA |
| HostCallerOptions | new(subject: Text, grants: Vec<ScopeGrant>) | Result<Self>, unique subject, nonempty valid grants |
| HostHttpIngressOptions | new(listen: SocketAddr, routes: Vec<HostHttpIngressRoute>) | Result<Self>, preserve Host connection limits |
| HostHttpIngressRoute | builder(path: Text, scope: HostHttpIngressScope, binding_id: Text, principal: Principal, profile: HostHttpIngressProfile) | HostHttpIngressRouteBuilder, build(self) returns Result<HostHttpIngressRoute>, default limits and empty allowlist |
| HostVisibilityOptions | new(cursor_key: SecretRef, scopes: Vec<HostVisibilityScope>) | Result<Self>, previous key absent |
| HostVisibilityScope | new(organization: Text, namespace: Text, environment: Text) | Result<Self> |
| HostHttpIngressScope and HostEventSourceScope | new(organization: Text, project: Text, environment: Text) | Result<Self> |
| HostBusinessAuditOptions | postgres(cursor_key: SecretRef, producers: Vec<HostAuditProducerOptions>) | Result<Self>, query uses existing default |
| HostAuditProducerOptions | new(producer_id: Text, attributes_schema: serde_json::Value) | Result<Self>, validate schema |
| HostSecretsOptions | vault(address: Text, authentication: HostVaultAuthentication) | existing Self, secret mount |
| HostS3ObjectStorageOptions | new(endpoint: Text, region: Text, bucket: Text) | existing Self, preserve existing limits and addressing |

For each optional field add with_FIELD(self, value: T) -> Self using the existing snake-case
field and its unwrapped type. Reuse existing methods unchanged. The two Postgres variant
setters with_modules and with_promise_escrow_key return Result<Self> and reject Stateless.
For HostAdapterSections use one consuming with_FIELD per section, including with_event_sources
taking the complete vector. Replace the section at the builder layer. Validate duplicate names
within lists and conflicts across sections at build. For nested non-exhaustive configuration
records without constructors add new(required fields in declaration order) -> Result<Self>.
For non-exhaustive variants use the snake-case variant as constructor with the same rule.
Use serde defaults for omitted fields. Keep all existing security checks at composition.

## Resolution

Resolve exactly one configuration document. A caller may apply explicit builder setters to
a decoded document. A supplied group replaces the entire group. Never merge lists or secret
references by position. Reject two independent roots. Use explicit values first, then only
existing environment fallbacks, then the Host defaults. In particular worker.concurrency wins
over worker_concurrency_environment. A missing value may use that fallback. No new ambient
environment discovery in pure preflight. An invalid explicit value never falls through.
Reject duplicate source keys before converting text into a map. A parsed object has no duplicate
history. Preserve existing CLI source rules and explicit endpoint overrides.

## Findings

13B generates StrictHostOptions from the schema using the owner in scripts/internal.
13C exposes HostOptions::preflight(&self) -> HostPreflightReport and the synchronous
preflightHostOptions(input: unknown): HostPreflightReport. Structural checks perform no I/O.
24A adds Flektor.preflight(options: FlektorCreateOptions): Promise<RuntimePreflightReport>.
The latter reads the selected installed manifest only. No download, listener or secret lookup.
Use camelCase below and snake_case for Rust fields. Return readonly arrays in TS, Vec in Rust.

```ts
interface HostFinding {
  readonly code: "INVALID_INPUT" | "CAPABILITY_UNAVAILABLE"
  readonly path: string
  readonly reason: "unknown" | "missing" | "invalid" | "duplicate" | "conflict" | "unsupported"
  readonly capability?: string
}
interface HostPreflightReport {
  readonly findings: readonly HostFinding[]
  readonly requiredCapabilities: readonly string[]
}
interface RuntimePreflightReport extends HostPreflightReport {
  readonly missing: readonly string[]
  readonly selectedProfile: "runtime" | "service" | "testing"
  readonly target: string
}
```

Use the public configuration path without the Host envelope prefix. Use decimal array indices
in brackets. Never interpolate unknown user keys, secret names or URLs. Point to their nearest
known parent or root. Emit INVALID_INPUT for shape, dependency or policy errors and
CAPABILITY_UNAVAILABLE for unsupported capabilities. The report is a local projection, not
a new wire error. Visit durability first, then the nine sections in the composition table,
then custom ports. Sort by path, reason and capability within a section, remove exact duplicates
and sort capability lists by byte order. Empty findings means structural success only. On a
missing manifest return a finding at runtime with reason missing. On unsupported target return
unsupported. Reject startup before acquisition when any finding remains. Preserve the existing
typed cause. Test precedence, malformed dynamic input and the same normalized findings in both
languages, including a valid structural report followed by failed real authentication.
