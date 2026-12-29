# Write a connector

A connector owns a provider-neutral operator contract. Keep external clients, credentials, network
policy, health, and readiness in its Host provider. The engine and plugin API never depend on it.

## Minimal deterministic example

The excerpt below adds an operation that says when an order arrives and derives its schemas from Rust
types. It needs the `json-schema-derive` and `runtime` features of `flektor-sdk`, and `schemars` with
`derive`. The full project, which also runs a workflow, is in
[`examples/connectors/minimal-rust`](../../examples/connectors/minimal-rust/README.md); see also the
[TypeScript version](../../examples/connectors/minimal-typescript/README.md).

<!-- run -->
```rust
use std::error::Error;

use flektor_sdk::plugins::api::{EffectClass, Invocation, OperatorError, OperatorRegistration};
use flektor_sdk::{Flektor, Scope, Workflow};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, JsonSchema)]
struct Destination {
    city: String,
}

#[derive(JsonSchema, Serialize)]
struct Delivery {
    message: String,
}

async fn estimate_delivery(
    destination: Destination,
    _: Invocation,
) -> Result<Delivery, OperatorError> {
    let days = match destination.city.as_str() {
        "Madrid" => "tomorrow",
        _ => "in three days",
    };
    let message = format!("Your order arrives in {} {days}.", destination.city);
    println!("{message}");

    Ok(Delivery { message })
}

/// The operation that a workflow can call. Its schemas come from the types above.
fn estimate_operation() -> Result<OperatorRegistration, Box<dyn Error>> {
    let operation =
        OperatorRegistration::from_fn("APP.SHIPPING:ESTIMATE_DELIVERY", estimate_delivery)
            .with_description("Says when an order arrives in a city.")
            .with_effect(EffectClass::Pure)
            .with_schemas::<Destination, Delivery>()
            .map_err(|_| "invalid operation schema")?;

    Ok(operation)
}
```

`from_fn` reports input decoding failures as `FLEKTOR.OPERATOR.INVALID_INVOCATION` with a
`details.path` entry and no rejected values, and output serialization failures as
`FLEKTOR.OPERATOR.INVALID_OUTPUT`. Schema derivation drops `title` and `description` annotations;
unsupported profile keywords fail before registration with a schema diagnostic.

Use `TypedOperator`, `TypedHandler`, and `StaticConnectorPackage` when the operation needs its own
state, or when you distribute it as a package with a version.

To run the connector in its own process, [package it](package-a-connector.md) with `flektorctl`.

## Provider and promotion

For external I/O, keep the contract under `connectors/<id>` and the implementation under
`connectors/<id>/provider`. The [plugin API](../../plugins/api/README.md) covers descriptors, invocation
data, cancellation, deadlines and typed errors, the SDK testing helpers cover network-fault and
redaction fixtures, and the [connector status](../reference/status.md) records what is promoted.

Declare the effect of every operation and where a provider receives the engine key. Give each operation
declared `idempotent` or `idempotent_by_key` a redelivery test that uses the provider fault fixtures and
the SDK `TestSession` helpers, so it runs the same activation identity twice.

## Checklist

- [ ] Package identity and operator kinds use a unique namespace.
- [ ] Input and output schemas, limits, and typed error outcomes are declared.
- [ ] Every operation declares an effect class and key placement where the provider deduplicates.
- [ ] External I/O, secrets, egress, and client lifecycle stay in the Host provider.
- [ ] Egress follows the trusted invocation organization, with one Host policy snapshot per attempt
      for provider I/O and capability callbacks; registry and sidecar process stay shared.
- [ ] Tenant operator allow-sets are checked at registration and Host admission; a provider never
      infers the organization from untrusted request metadata.
- [ ] Cancellation and deadlines are checked before and during provider work.
- [ ] Idempotent claims have provider redelivery coverage using the SDK test helpers.
- [ ] Tests cover success, a provider fault, limits, redaction, and cancellation as applicable.
- [ ] The package passes validation outside the repository checkout.

See [connector ownership](../../connectors/README.md), the [plugin API](../../plugins/api/README.md) and
the [connector feature fiches](../features/18-connectors.md) before adding a package or provider.
