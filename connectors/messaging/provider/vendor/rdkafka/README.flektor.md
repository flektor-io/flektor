# Flektor `rdkafka` resolver patch

This is the upstream `rdkafka` 0.40.0 source and MIT license, with a narrow Flektor patch.
The patch adds `ClientContext::resolve_addresses` and installs librdkafka's resolver callback
per client. The default context still uses the operating system resolver. Flektor's messaging
context returns only egress-authorized addresses, so a missing pin fails closed while librdkafka
retains the original broker hostname for TLS certificate verification.

Keep this patch small and rebase it only when updating the upstream `rdkafka` version. Do not
change the vendored protocol implementation or other client behavior.

The normalized `Cargo.toml` declares no `[[test]]` targets. The upstream integration tests need a
Kafka broker, the workspace excludes this package from test runs, and the published manifest named
test files that the package does not ship, which made `cargo fmt --check` fail.
