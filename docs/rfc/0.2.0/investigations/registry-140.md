# Review of the registry proposal and adoption in 0.2.0

[PR 140](https://github.com/flektor-io/flektor/pull/140) reviewed via gh at
`e045a78864c478e277142cad453e28a304bdf540`. The owner selected
0.2.0 and retained owner signatures alongside registry provenance. The local
[implementation RFC](../../0030-connectors-from-package-registries.md) uses 0030 because
0012 already names the compatibility plan. Do not merge the original draft as another 0012.
Reconcile its README entry and preserve the PR attribution when integrating upstream.

## Evidence and implications

The [catalog](../../../../plugins/manager/publication-catalog.json) lists 15 packages and
87 variant-target pairs over six targets. Summing the lengths of variants alone yields 15.
The proposal therefore needs 15 JS wrappers plus 87 payload packages at this snapshot.
Only five of 30 connector and provider manifests presently allow publication. Publishability
is separate from an actual publication receipt. Keep a generated mapping of connector ID,
descriptor, feature set, target, SDK version, origin and availability. Unsupported targets
must have a tested negative case. Recompute rows instead of requiring every cross product.

| 0.2.0 owner | Implement now | RFC 0030 work in the same release |
| --- | --- | --- |
| 12A/B | Capture declared, packaged, configured and exercised status by exact source and target. | New lock schema, publisher identities and version policy. |
| 13C, 24A/B | Distinguish missing capability, absent provider and unsupported platform before acquisition. | Explicit npm provider selection and resolution from the consuming project. |
| 18A/B, 24C | Keep remote port routing and credentials scoped to the selected Host. | Sidecar secret mediation with explicit operation-level authorization. |
| 25A–C | Run identical operation fixtures for built-ins, linked providers and verified sidecars where available. | Registry installation of 30 crates and 102 packages. |
| 25D, 26A | Preserve manager receipts, permission enforcement, safe errors and lifecycle cleanup. | A new verified installation route with equivalent evidence. |
| 27B, 29A/B | Prove four bundled names, packaged imports, absence handling and offline locked launch. | New connector name union, registry install tests, publication and retirement. |

## Adopted changes to the original draft

1. Keep registry delivery separate from trust. Use a detached owner-signed, immutable per-target
   artifact manifest plus registry provenance. Bind package ID, version, target, executable and
   descriptor digests, permitted profile and permission set. Verify before issuing a manager
   receipt. A new executable, descriptor, permission set, target or profile invalidates consent.
   A mutable local lock alone cannot prove initial origin. Preserve third-party trust roots.
   See the [receipt type](../../../../plugins/api/src/api/neutral/credential.rs) and
   [admission policy](../../../../docs/security/plugin-trust-model.md).
2. A local Cargo build of a provider has no guaranteed byte identity with a release executable.
   Treat linked Rust libraries as application code. For a locally built CLI sidecar require
   explicit local trust and consent or a verified matching artifact. Do not mint an official
   receipt solely from Cargo.lock. Test rebuilding with changed features and a different target.
3. Pin the source in the lock. Resolve an explicit project path only when selected. Resolve
   the wrapper from the application, the binary from that wrapper's exact optional dependency,
   and globally installed CLI assets through a declared installation root. A metadata-only
   wrapper has no executable shim. Do not assume npm installs a sibling executable. No PATH
   scan, downloads during startup or fallback after an integrity error. Test monorepos, missing
   optional dependencies, global installs, unsupported libc, offline starts and relocation.
4. Keep implicit selection of the four bundled names unchanged. A separately installed package
   must never override them implicitly. Require prepare plus consent for registry sidecars.
   Validate package origin and profile before starting a workflow. Linux isolation remains
   conditional on enforcement. Never promote an unavailable isolated profile to trusted-native.
5. Reconcile the Rust example with [Host composition](../../../../sdk/rust/src/host/composition.rs).
   The provider factory consumes ConnectorProviderContext and returns a capability provider.
   A connector profile is required. Current SQL package construction is on
   [SqlProvider](../../../../connectors/sql/provider/src/provider.rs), while the
   [connector crate](../../../../connectors/sql/src/lib.rs) exposes SqlConnector. Keep the
   provider constructor in the provider library and specify its egress and secret dependencies
   via neutral contracts. Do not introduce a connector dependency on the SDK or Host.
6. Read existing locks unchanged throughout the overlap. Write a new lock only on explicit
   update after resolving, verifying and obtaining consent for all selected targets. On failure
   keep the previous lock and cache valid. Require a clean offline reproduction and rollback.
   Retire renewal only after the last supported index consumer expires. A static signed index
   embedded in an immutable tarball cannot be renewed in place. Separate validity for fresh
   admission from offline use of an already verified install. Do not base cutover solely on
   a version number. Validate current registry limits at publication planning time.

These recommendations concern 0.2.0. The implementation adds lock v2 while retaining v1.
Only the owner may sign or publish. No trust root or release bundle is retired in this release.
