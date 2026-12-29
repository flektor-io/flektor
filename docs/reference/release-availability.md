# Release availability

This page is generated from the release manifests, the native Host inventory, the publication
catalog, and the [publication receipts](../releasing/README.md#publication-receipts). Update those
sources and run `./scripts/sync_generated.sh --write --only references`.

Release candidate: `0.1.0`. A product keeps its own version. Whether two
components work together depends on their
[compatibility ranges](versioning-policy.md#compatibility-baselines), not on these versions.

`planned` means selected for the release without evidence that the artifact exists; `deferred` means
selected for a later release; `excluded` means that the target is not supported. `built`,
`validated`, `published`, and `withdrawn` come from a receipt. A dash means that no artifact is
declared for the target.

| Kind | Product | Version | Any target | `aarch64-apple-darwin` | `aarch64-pc-windows-msvc` | `aarch64-unknown-linux-gnu` | `aarch64-unknown-linux-musl` | `x86_64-apple-darwin` | `x86_64-pc-windows-msvc` | `x86_64-unknown-linux-gnu` | `x86_64-unknown-linux-musl` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| cargo | `flektor-contracts` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cargo | `flektor-core` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cargo | `flektor-host` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cargo | `flektor-plugin-sdk` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cargo | `flektor-runtime` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cargo | `flektor-sdk` | 0.1.0 | published | — | — | — | — | — | — | — | — |
| cli | `flektorctl` | 0.1.0 | — | published | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-cache` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-data-plane` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-data-validation` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-dataframe` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-decision-table` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-docker` | 0.1.0 | — | validated | — | validated | validated | — | — | validated | validated |
| connector | `flektor-http` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-kubernetes` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-messaging` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-python` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-reconcile` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-s3` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-shell` | 0.1.0 | — | — | — | validated | validated | — | — | validated | validated |
| connector | `flektor-sql` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| connector | `flektor-ssh` | 0.1.0 | — | validated | — | validated | validated | — | validated | validated | validated |
| native-host | `flektor-native-host` | 0.1.0 | — | validated | excluded | validated | validated | excluded | validated | validated | validated |
| npm | `@flektor-io/runtime-*` | 0.1.0 | — | published | — | published | published | — | published | published | published |
| npm | `@flektor-io/sdk` | 0.1.0 | published | — | — | — | — | — | — | — | — |
