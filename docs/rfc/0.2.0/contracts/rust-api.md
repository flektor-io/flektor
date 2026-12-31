# Rust facade specification

[Guide](../README.md) · [exports](../../../../sdk/rust/src/lib.rs) · [consumer](../examples/rust/README.md)

These are target signatures for public API review. Preserve existing module paths. Use
flektor_sdk for Flektor, Scope, Workflow, FlektorConnection, StorageOptions and HostOptions.
Use flektor_sdk::host for HostAdapterSections and provider configuration. Keep authoring as the
default. Select client for remote sessions, runtime for managed creation, postgres for durable
storage and the [individual provider flags](adapter-composition.md). Keep kernel independent.
Verify each addition with an external crate and review the public API baseline.

## PR 27A

Proposed declarations, shown without bodies. Export new wrapper and outcome types from the root
under protocol. Put methods on Flektor and ScopedFlektor using the existing scoped worker.

```text
pub async fn register_typed<I, O>(
    &self, definition: impl WorkflowRegistrationSource
) -> Result<TypedWorkflow<'_, I, O>, FlektorError>
where I: Serialize, O: DeserializeOwned

impl<I: Serialize, O: DeserializeOwned> TypedWorkflow<'_, I, O> {
    pub fn registration(&self) -> &WorkflowRegistration
    pub async fn run(&self, input: I) -> Result<TypedOutcome<O>, FlektorError>
    pub async fn run_with_options(&self, input: I, options: StartOptions)
        -> Result<TypedOutcome<O>, FlektorError>
    pub async fn start(&self, input: I) -> Result<TypedHandle<O>, FlektorError>
    pub async fn start_with_options(&self, input: I, options: StartOptions)
        -> Result<TypedHandle<O>, FlektorError>
}
impl<O: DeserializeOwned> TypedHandle<O> {
    pub fn raw(&self) -> &ExecutionHandle
    pub async fn result(&self) -> Result<TypedOutcome<O>, FlektorError>
    pub async fn close(&self) -> Result<(), FlektorError>
}
impl<O> TypedOutcome<O> {
    pub fn status(&self) -> ExecutionStatus
    pub fn non_success(&self) -> Option<&ExecutionResult>
    pub fn require_success(self) -> Result<O, FlektorError>
}
```

Borrow the scoped worker for the session lifetime and own the registration. The type parameters
describe the codec and do not imply storing input. No global type cache, additional thread bounds
or cloned session. Preserve the pinned target when a tag moves. Re-register explicitly for a new
version. Only a private decoder may consume the bound handle result. Check the pinned
workflow ID and version. A succeeded or legacy completed result with output is success.
Return Succeeded from status() in either case. Retain the actual status for diagnostics.
Preserve every other raw outcome via non_success(). Never decode it as O. A missing payload
is an invalid response. Explicit JSON null is a value. Apply the
[typed execution rules](../decisions.md#typed-execution) before converting to Option.
require_success consumes the wrapper and preserves the structured failure cause.

## PRs 13A and 13C

Add HostDurabilityOptions::postgres(connection: SecretRef) returning the existing Postgres
variant with default schema, base, module list and escrow. Supply fallible with_modules and
with_promise_escrow_key helpers. Add HostCoordinationOptions::redis(endpoint: &str, namespace:
&str) returning Result<Self, HostConfigError> with unset credentials and default components.
Use the existing secret reference type and validators. Use SecretRef::new from flektor_contracts::ports. See the [exact signatures](host-api.md).

Provide HostVisibilityScope::new(organization, namespace, environment), a key-plus-scopes
constructor and previous-key setter. Add consuming with_coordination and with_visibility on
HostAdapterSections. For the other sections require the existing mandatory serde fields as
constructor inputs. Keep variants non-exhaustive. Reuse Vault and S3 constructors. Add
HostOptions::preflight(&self) returning a report of ordered findings and required capabilities
without I/O. No new mandatory fields on existing public literals. Feed the validated options to
Flektor::builder(scope).options(options).build().await.

## Shared controls

PR 14B adds an is_result_consumed predicate over existing errors. PR 15A keeps raw
ControlRequest.action as String and delegates both input forms to the typed owner. PR 15B
retains executions().control_receipt and exposes safe command identity after interrupted sends.
PR 16B checks Artifacts::read_range and read before advancing offsets. PR 23A adds
workflow_tag_history(query) to the admin client with a typed page and optional cursor and actor.
Reuse existing set_rollout_policy and repin(execution, expected_revision: i64, command_id).
Represent missing fields as absent and retain revision precision on every transport.

## Constructor acceptance matrix

Proposed names below identify the public constructor on the relevant host type. Accept owned
values for stored fields and reuse the configuration owner for validation. Add fallible builders
for records with several optional fields. Validate cross-section predicates at preflight after
all setters have run. Do not require credentials for an intermediate builder state.

| Type and entry | Required input | Setter and negative case |
| --- | --- | --- |
| HostJobQueueOptions::kafka | bootstrap servers, topic, group ID | topology, security, message and in-flight limits. Reject external plaintext. |
| HostEventSourceOptions::kafka | name, servers, topic, group ID, HostEventSourceScope | binding ID defaults to name. Reject sharing the internal job topic. |
| HostEventSourceScope::new | organization, project, environment | Keep project spelling here, namespace in visibility. |
| HostIdentityOptions::new | issuer, JWKS URL, callers | optional CA file. Reject plaintext JWKS and repeated subjects. |
| HostCallerOptions::new | subject and scoped grants | Reject invalid or empty grants. |
| HostHttpIngressOptions::new | listen address and routes | concurrency and connection limits. Reject duplicate routes. |
| HostHttpIngressRoute::builder | path, scope, binding ID, principal, profile | require profile-specific credentials, limits and address restrictions before build |
| HostBusinessAuditOptions::postgres | cursor key reference and producers | query defaults preserved. Reject missing audit module. |
| HostAuditProducerOptions::new | producer ID and attributes schema | reject duplicate producer IDs and invalid schemas |
| HostSecretsOptions::vault | address and authentication | reuse existing mount and renewal policy |
| HostS3ObjectStorageOptions::new | endpoint, region, bucket | reuse existing component selection and credential validation |

Add one fixture per row to an external consumer. Serialize and round-trip through the current
wire configuration and TS reader. Verify that omitted optional values retain their old defaults.
