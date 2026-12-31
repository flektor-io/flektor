# Connector distribution targets

[RFC 0030](../../0030-connectors-from-package-registries.md) · [catalog](../../../../plugins/manager/publication-catalog.json)

Target release 0.2.0. Use these exact triples in locks. The right column is the npm suffix.
Use the Cargo package in the catalog and its connector contract crate. Every row below needs
a provenance record, signed manifest, per-target SBOM, license, notices and size check.
The current lanes are trusted-native. Never treat a registry install as proof of isolation.

| Triple | Suffix |
| --- | --- |
| aarch64-apple-darwin | darwin-arm64 |
| x86_64-unknown-linux-gnu | linux-x64-gnu |
| aarch64-unknown-linux-gnu | linux-arm64-gnu |
| x86_64-unknown-linux-musl | linux-x64-musl |
| aarch64-unknown-linux-musl | linux-arm64-musl |
| x86_64-pc-windows-msvc | win32-x64-msvc |


| Wrapper under @flektor-io/ | Provider | Sidecar build features | Supported suffixes | Reject |
| --- | --- | --- | --- | --- |
| connector-http | flektor-connector-http-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-s3 | flektor-connector-s3-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-sql | flektor-connector-sql-provider | sql-postgres, sql-mysql | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-shell | flektor-connector-shell-provider | none | linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl | darwin-arm64, win32-x64-msvc |
| connector-docker | flektor-connector-docker-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl | win32-x64-msvc |
| connector-kubernetes | flektor-connector-kubernetes-provider | kubernetes | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-ssh | flektor-connector-ssh-provider | ssh | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-python | flektor-connector-python-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-dataframe | flektor-connector-dataframe-provider | dataframe | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-data-validation | flektor-connector-data-validation-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-decision-table | flektor-connector-decision-table-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-reconcile | flektor-connector-reconcile-provider | none | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-messaging | flektor-connector-messaging-provider | messaging-kafka, messaging-amqp, messaging-sqs | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-cache | flektor-connector-cache-provider | cache-redis | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
| connector-data-plane | flektor-connector-data-plane-provider | data-plane-postgres | darwin-arm64, linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, linux-arm64-musl, win32-x64-msvc | — |
