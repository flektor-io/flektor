# SDKs

## Owns

Public Rust and TypeScript SDK packages, their package metadata, and the capability matrix for
the supported SDKs.

## Depends on

Versioned contracts, the Rust owner packages consumed by `flektor-sdk`, and the TypeScript Host
bridge used by `@flektor-io/sdk`.

## Does not own

Engine behavior, connector provider implementations, plugin hosting, or the workspace checks that
package and validate SDK artifacts.

Flektor defines two SDKs and a separate Plugin SDK. For current publication status, see the
[release checklist](../docs/releasing/README.md).

| Product | Source | Responsibility |
| --- | --- | --- |
| Rust SDK, `flektor-sdk` | [`rust/`](rust/) | Workflow authoring, managed and remote Host sessions, workers, and opt-in integrations |
| TypeScript SDK, `@flektor-io/sdk` | [`typescript/`](typescript/README.md) | TypeScript authoring, Host sessions, workers, plugins, and testing helpers |
| Plugin SDK, `flektor-plugin-sdk` | [`../plugins/api/`](../plugins/api/README.md) | Neutral plugin and connector contracts |

The TypeScript SDK runs a stateless embedded Host in the consumer process by default. The Rust SDK
defaults to the `authoring` profile; consumers that start a local stateless Host select the
`runtime` profile. Neither needs a separate server or database for stateless workflows. Flektor and its first-party
packages are MIT licensed. The generated [SDK differences](../docs/reference/sdk-differences.md)
page lists capabilities whose availability differs between the two SDKs.

The Rust SDK and its owner crates are ordinary Cargo packages compiled directly from their source
directories. The supported Rust facade is defined by `sdk/rust`; see the
[architecture map](../ARCHITECTURE.md) for package ownership and dependencies. The TypeScript
package consumes the versioned contract bundle and the Rust Host bridge. Package manifests describe
source identities; release records describe actual publication and availability.

## Metadata

SDK-specific JSON inputs are grouped under [`metadata/`](metadata/):

- `ci/`: supported SDK toolchain and CI matrix.
- `conformance/`: shared facade, session, response-limit, and native-bridge examples.
- `generated/`: digests for generated contract and SDK outputs.
- `inventory/`: Host targets, session surface, and typed configuration inventories.

The product capability matrix is versioned in
[`contracts/1.0.0/sdk-capability-matrix.json`](../contracts/1.0.0/sdk-capability-matrix.json).
It is the source for SDK availability and support-ring claims; package presence alone does not imply
a supported feature. Each release states the Core, Extended, and Incubating rings.

## Validation

Run the workspace checks from the repository root:

```sh
./scripts/check.sh
./scripts/check.sh sdk-features
```

For TypeScript changes, run `bun install --frozen-lockfile` and `bun run check` from
`sdk/typescript/`. See the [Rust SDK guide](rust/src/README.md), [TypeScript guide](typescript/README.md),
and [scripts guide](../scripts/README.md) for feature-specific validation and generation.
