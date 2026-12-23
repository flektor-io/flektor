# Write a connector

A connector owns a provider-neutral operator contract. Keep external clients, credentials, network
policy, health, and readiness in its co-located Host provider package. The engine and neutral plugin
API do not depend on provider code.

## Minimal deterministic example

This example derives schemas from Rust types and adapts one in-process typed operator. Enable the
`json-schema-derive` feature on `flektor-sdk` and add `schemars` with its `derive` feature. The full
project is in [`examples/connectors/minimal-rust`](../../examples/connectors/minimal-rust/README.md).

<!-- run -->
```rust
use std::error::Error;
use std::future::Future;
use std::sync::Arc;

use flektor_sdk::plugins::api::{
    ConnectorPackage, EffectClass, EffectDeclaration, Invocation, OperatorDescriptor,
    OperatorError, OperatorRegistration, StaticConnectorPackage,
};
use flektor_sdk::plugins::{TypedHandler, TypedOperator};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, JsonSchema)]
struct EchoInput {
    value: String,
}

#[derive(JsonSchema, Serialize)]
struct EchoOutput {
    value: String,
}

struct EchoOperator;

impl TypedOperator for EchoOperator {
    type Input = EchoInput;
    type Output = EchoOutput;

    fn call(
        &self,
        input: Self::Input,
        _invocation: &Invocation,
    ) -> impl Future<Output = Result<Self::Output, OperatorError>> + Send {
        async move { Ok(EchoOutput { value: input.value }) }
    }
}

fn package() -> StaticConnectorPackage {
    let mut descriptor = OperatorDescriptor::typed::<EchoOperator>("FLEKTOR.EXAMPLE:ECHO")
        .expect("Echo input and output schemas use the Flektor profile");
    descriptor.label = "Echo".into();
    descriptor.description = "Returns the supplied value.".into();
    descriptor.category = "utility".into();
    descriptor.icon = "echo".into();
    descriptor.effect = Some(EffectDeclaration::fixed(EffectClass::Pure));
    let registration =
        OperatorRegistration::new(descriptor, Arc::new(TypedHandler::new(EchoOperator)));
    StaticConnectorPackage::from_registrations(
        "flektor-echo",
        "flektor.example",
        "0.1.0",
        vec![registration],
    )
}

fn main() -> Result<(), Box<dyn Error>> {
    package().validate()?;
    Ok(())
}
```

The documentation verifier copies this project outside the checkout, substitutes the locally built
SDK artifact, and runs `cargo run --offline`.

`TypedHandler` reports input decoding failures as `FLEKTOR.OPERATOR.INVALID_INVOCATION` with a
`details.path` entry. It does not include rejected input values in the error message. An output
serialization failure returns `FLEKTOR.OPERATOR.INVALID_OUTPUT`. Schema derivation strips the
non-contract `title` and `description` annotations; unsupported profile keywords fail before
package registration with a schema diagnostic.

## Package it as a separate process

`flektorctl` creates a project whose connector runs in its own process, checks it, and writes a local
package. The commands read and write local files only. They need no context, organization, or Host.

```text
flektorctl plugin init my-echo
cd my-echo
cargo build --release
flektorctl plugin test .
flektorctl plugin validate .
flektorctl plugin package . --out dist
```

- `init` creates an echo operator, its fixtures, and `flektor-plugin.json`, which declares the
  permissions. It asks for none. It never writes into a directory that contains files. The Flektor
  packages are not published yet, so add `--sdk-source <checkout>` to build against a local checkout.
- `test` starts the executable, sends each input in `fixtures/`, and compares the output or the error
  code. The report names the cases that failed, never their values.
- `validate` compares the package identity and operator descriptors that the executable reports with
  the package rules. It prints the hash that a user accepts for the permissions.
- `package` writes an archive that `flektorctl plugin install` can read. Equal inputs produce equal
  bytes. The archive is unsigned; publishing and signing are separate steps.

`init` never runs code. The other commands run the executable of the project, so use them only with
code that you trust.

## Provider and promotion

For external I/O, keep the contract under `connectors/<id>` and the implementation under
`connectors/<id>/provider`. Use the [plugin API](../../plugins/api/README.md) for descriptors,
invocation data, cancellation, deadlines, and typed errors. Use the SDK testing helpers for
reusable network-fault, cancellation, and redaction fixtures. The [generated connector status](../reference/status.md)
shows each package's current status; promotion checks and operation evidence live beside the
owning connector provider.

Declare the effect of every operation and document whether a provider consumes the engine key and
where it receives that key. Add a redelivery test for each operation declared `idempotent` or
`idempotent_by_key`; use the provider fault fixtures together with the SDK `TestSession` redelivery
helpers so the test exercises the same activation identity twice.

## Checklist

- [ ] Package identity and operator kinds use a unique namespace.
- [ ] Input and output schemas, limits, and typed error outcomes are declared.
- [ ] Every operation declares an effect class and key placement where the provider deduplicates.
- [ ] External I/O, secrets, egress, and client lifecycle remain in the Host provider.
- [ ] Resolve egress from the trusted invocation organization; the Host selects one policy snapshot
      for the attempt and applies it to provider I/O and capability callbacks. The policy is
      organization-specific while the registry and sidecar process remain shared.
- [ ] Keep tenant operator allow-set checks at workflow registration and Host admission; a connector
      provider must not infer organization identity from untrusted request metadata.
- [ ] Cancellation and deadlines are checked before and during provider work.
- [ ] Idempotent claims have provider redelivery coverage using the SDK test helpers.
- [ ] Tests cover success, a provider fault, limits, redaction, and cancellation as applicable.
- [ ] The package passes validation outside the repository checkout.

See [official connector ownership](../../connectors/README.md), the
[plugin API reference](../../plugins/api/README.md), and the
[connector feature fiches](../features/18-connectors.md) before adding a package or provider.
