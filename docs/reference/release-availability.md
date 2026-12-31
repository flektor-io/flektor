# Release availability

This page is generated from the release manifests, the native Host inventory, the publication
catalog, and the [publication receipts](../releasing/README.md#publication-receipts). Update those
sources and run `./scripts/sync_generated.sh --write --only references`.

Release candidate: `0.1.2`. A product keeps its own version. Whether two
components work together depends on their
[compatibility ranges](versioning-policy.md#compatibility-baselines), not on these versions.

Earlier releases with receipts, not repeated below: `0.1.0`, `0.1.1`.

`planned` means selected for the release without evidence that the artifact exists; `deferred` means
selected for a later release; `excluded` means that the target is not supported. `built`,
`validated`, `published`, and `withdrawn` come from a receipt. A dash means that no artifact is
declared for the target.

| Kind | Product | Version | Any target | `aarch64-apple-darwin` | `aarch64-pc-windows-msvc` | `aarch64-unknown-linux-gnu` | `aarch64-unknown-linux-musl` | `x86_64-apple-darwin` | `x86_64-pc-windows-msvc` | `x86_64-unknown-linux-gnu` | `x86_64-unknown-linux-musl` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| cargo | `flektor-cli` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-connector-decision-table` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-connector-http` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-connector-http-provider` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-connector-s3` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-connector-s3-provider` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-contracts` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-core` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-host` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-infrastructure-identity-oidc` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-plugin-sdk` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-runtime` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cargo | `flektor-sdk` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| cli | `flektorctl` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-cache` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-data-plane` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-data-validation` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-dataframe` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-decision-table` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-docker` | 0.1.2 | — | planned | — | planned | planned | — | — | planned | planned |
| connector | `flektor-http` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-kubernetes` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-messaging` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-python` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-reconcile` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-s3` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-shell` | 0.1.2 | — | — | — | planned | planned | — | — | planned | planned |
| connector | `flektor-sql` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| connector | `flektor-ssh` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| native-host | `flektor-native-host` | 0.1.2 | — | planned | excluded | planned | planned | excluded | planned | planned | planned |
| npm | `@flektor-io/cli` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
| npm | `@flektor-io/cli-*` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| npm | `@flektor-io/runtime-*` | 0.1.2 | — | planned | — | planned | planned | — | planned | planned | planned |
| npm | `@flektor-io/sdk` | 0.1.2 | planned | — | — | — | — | — | — | — | — |
