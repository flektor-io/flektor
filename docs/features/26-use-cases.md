<a id="casos-de-uso"></a>
# Use cases and examples

See [recipes and examples](#recetas-y-ejemplos-completos) for links to tested snippets and their
limits.

<a id="resumen"></a>
## Summary

The following use cases derive from existing models, ports, and connectors. Production viability
depends on a host implementing the required persistence, identity, egress, and capabilities.

| Use case | Components | Risk / when not to use it |
| --- | --- | --- |
| Data pipeline | graph, `DATA:FRAME`, `DATA_PLANE:QUALITY/LOAD/CDC_WINDOW`, SQL, artifacts | Requires an artifact/DB/ledger/capability backend. `LOAD` makes the commit visible, and `SQL:QUERY` does not automatically provide idempotency. |
| Durable automation | document, `DELAY`, `WAIT_EVENT`, `ExecutionStore`, scheduler | Avoid when a simple ephemeral task is sufficient. |
| HTTP/S3/SSH/Kubernetes integration | plugin API + connector + host egress/secrets | Requires policy, credentials, and an idempotency key. |
| Long-running/resumable job | suspension, retry, durable activation, replay | Avoid if the provider cannot tolerate redelivery. |
| Branches/parallelism | `edges` (`from.all`/`to.any`), ForEach, queue/flow control | Do not assume global ordering or exactly-once behavior. |
| Human approval | `HUMAN_TASK`, pending state, and port | No productized UI is included. |
| Distributed execution | protocol, worker stream, remote ports, membership | Local memory alone is insufficient when HA is required. |

<a id="diseno-representativo"></a>
<a id="diseño-representativo"></a>
## Representative design

Start a pipeline from an event or input, use `edges` for dependencies, use `SET` for variables,
isolate each connector effect with timeout/retry/idempotency, and persist through `ExecutionStore`.
For an approval, suspend at a human task, receive completion through the port, and continue through
a durable wake. These designs use existing components; they are not examples of an external engine
API without an SDK.

<a id="fuentes"></a>
## Sources

`engine/host-api/src/domain/node/control_node.rs`, `engine/runtime/src/`,
`engine/host-api/src/ports/` and the [connector inventory](18-connectors.md).

<a id="recetas-y-ejemplos-completos"></a>
## Recipes and complete examples

### Summary

Author and run workflows through the SDKs: `flektor-sdk` for Rust and `@flektor-io/sdk` for TypeScript.
The [examples](../../examples/README.md) are complete programs. This table links to the Rust snippets
of each topic and states its limits.

| Requested recipe | Snippet/document | Status |
| --- | --- | --- |
| Values and digest | [02](02-rust-fundamentals-and-public-api.md), [03](03-values-types-and-serialization.md) | Compiles with published crates. |
| Minimal plugin | [02](02-rust-fundamentals-and-public-api.md) | Compiles with the plugin API and `async-trait`. |
| Minimal workflow | [07](07-workflow-definition-and-composition.md) | Runs with `flektor-sdk`. |
| Expressions | [expressions](03-values-types-and-serialization.md#expresiones-y-evaluación) | Runs with `flektor-sdk`. |
| Branches/join | [control flow](07-workflow-definition-and-composition.md#control-de-flujo) | Runs with `flektor-sdk`. |
| Errors/retry/idempotency | [10](10-errors-failures-and-classification.md), [retries](09-deterministic-replay-and-durable-execution.md#retries-backoff-y-recuperación), [idempotency](09-deterministic-replay-and-durable-execution.md#idempotencia-y-efectos-secundarios) | Workflow policies, or the plugin API for an operation. |
| Persistence/resumption/remote | [15](15-persistence-and-storage.md), [16](16-runtime.md), [20](20-host-workers-and-remote-execution.md) | Needs a durable Host. |
| Plugin/connector | [17](17-plugins.md), [18](18-connectors.md) | Public package API; the SDKs include the official connectors. |

<a id="receta-package-de-plugin-verificable"></a>
### Recipe: verifiable plugin package

Start from the Echo handler in [02](02-rust-fundamentals-and-public-api.md). Create an
`OperatorDescriptor` with nonempty schemas, an `OperatorRegistration`, and a
`StaticConnectorPackage::from_registrations`, then call `ConnectorPackage::validate`. This is the
exact sequence in the `neutral_package_validates_and_fingerprints_deterministically` test in
`plugins/api/src/api/neutral.rs`; consult that test to avoid inventing descriptor fields.

<a id="resultado-esperado-y-fallos"></a>
### Expected result and failures

The handler returns `OperatorOutput` or `OperatorError`; invalid registration fails for a namespace,
schema, backend/mode, or duplicate. A production solution adds a Host to register the package,
provide services, and persist transitions. No compilable recipe is provided here because that API
is excluded and unpublished.
