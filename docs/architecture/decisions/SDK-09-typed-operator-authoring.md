# SDK-09: Typed operator authoring in Rust

**Outcome:** Implemented.

**Context:** An operator author writes JSON Schemas as Map<String, Value>, reads input with invocation.input.get("value"), and implements OperatorHandler with async_trait. A generic typed adapter, without a procedural macro (the flektor-macros crate was removed earlier), would derive schemas from Rust types and deserialize input once.

**Decision:** flektor-plugin-sdk owns TypedOperator, TypedHandler, path-aware deserialization, the stable output error code, and the json-schema-derive implementation. flektor-sdk reexports the typed authoring API and forwards the opt-in feature. The adapter borrows the invocation JSON while deserializing, then passes the original invocation context to the typed operator. Error details contain the path and omit rejected values. The minimal Rust connector and its guide use OperatorDescriptor::typed; API baselines, the Rust session inventory, feature 17, feature 24, and the feature index are synchronized. verify_quickstarts.py --languages rust --include-connectors could not package flektor-contracts in this offline environment because the local package index lacks flektor-plugin-sdk. The Rust documentation verifier and an external source-consumer…

**Evidence:** cargo test -p flektor-plugin-sdk --all-features --locked: 114 tests passed; the Linux-only sandbox integration target was selected on macOS but ran zero tests. Typed input, stable output serialization error, nested $defs/$ref schema derivation, profile rejection, and annotation removal have focused coverage. ./scripts/check.sh docs compiles the updated Rust example outside the checkout. A separate offline quickstart packaging run stops before the example at cargo package because the local registry index does not contain the workspace flektor-plugin-sdk; a temporary external project using the workspace package sources compiles and runs the example successfully. Public API snapshots are regenerated with ./scripts/sync_generated.sh --write --only api and…

**Consequences:** Additive API. One deserialization per call, the same as manual code.

**Source:** [`docs/RFC/RFC-SDK-09-typed-operator-authoring.md`](../../RFC/RFC-SDK-09-typed-operator-authoring.md). **Related commit:** ["3317f259ec4f"](https://github.com/flektor-io/flektor/commit/3317f259ec4f43466d7a99fcce730dc96fd446bb).
