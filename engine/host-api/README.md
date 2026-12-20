# Flektor Contracts

`flektor-contracts` publishes the canonical Rust domain and port contracts for external adapters
and Host composition. It provides the same types consumed by Flektor's engine and SDK, so
implementations do not need conversions at the Host boundary. Its source lives under `engine/host-api`; that directory contains the implementation owned by this package.

The default feature set contains no engine runtime, database driver, connector implementation, or
plugin runtime. `egress-policy` exposes the egress authorization ports and policy types
(`EgressAuthorizer`, `EgressPolicy`, `AuthorizedUrl`, `PinnedAddresses`) with only URL parsing, so
Core can enforce hermetic activities without an HTTP client. `tls-provider` exposes
`tls::initialize_tls_provider`, which installs the process-wide Rustls `ring` provider once; every
client built on the workspace `reqwest` (`rustls-no-provider`) must call it first. `http-egress`
implies `egress-policy` and `tls-provider` and adds the bounded HTTP client helper used to connect
only to Host-authorized DNS addresses; `egress::initialize_tls_provider` re-exports the same
function. Host composition installs the provider once before the Host is exposed, the SDK session
client installs it whenever `protocol` builds an HTTP client, and direct client-pool construction
also ensures it is installed. Certificate verification settings stay unchanged. The opt-in `remote-url` feature
supplies URL parsing for remote workflow references; without it, URL-shaped references are rejected
while opaque references remain available. The opt-in `yaml` feature supplies workflow YAML parsing;
JSON remains available without it. The plugin SDK dependency supplies the shared neutral JSON
Schema profile without introducing a dependency back to Host APIs.

The domain and port modules in this package are the canonical definitions. Consumers depend on
`flektor-contracts` directly; no compatibility packages duplicate or reexport this owner.

The Host connector execution port carries the immutable catalog of approved connector ceilings.
Runtime configuration derives connector defaults, fields, hard bounds, and reload metadata from
that catalog; providers and installed plugin descriptors cannot add entries or increase a bound.
The catalog keeps the existing runtime-config JSON contract while leaving connector-specific
limits outside the runtime registry source.
