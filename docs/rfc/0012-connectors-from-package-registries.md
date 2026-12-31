# RFC 0012: Distribute connectors through crates.io and npm

- **Status:** Draft
- **Target:** 0.2.0
- **Depends on:** [RFC 0011](0011-publish-cli.md) for the CLI packages.

## Summary

The first-party connectors are installed with Cargo and npm, like any other dependency. A Rust
application links a connector and its provider into its own binary. A JavaScript application, and
`flektorctl`, run the connector sidecar that an npm or Cargo package installed. The first-party
GitHub release bundles and their signed index are deprecated in one release and removed in a later
one.

## Motivation

- A dependency on a connector is visible in `Cargo.lock`, `package-lock.json`, or `bun.lock`, and
  follows the mirrors, proxies, caches, and audit tools that a team already uses.
- Offline and air-gapped builds need no separate step: `cargo vendor` or the npm cache covers the
  connectors with the rest of the dependencies.
- A Rust application cannot use most first-party providers without writing them, because the
  provider crates are not published.
- Releases maintain a second package manager: a signed index, its renewal, a download cache, and a
  lock file.

## Current state

Read from the source on 2026-12-31.

- `plugins/manager/publication-catalog.json` lists 15 connectors and 87 native package and target
  variants. Each release attaches one `.tar.zst` archive and one SBOM per variant, about 1.5 MB
  each and about 12 MB for DataFrame.
- `flektorctl components prepare` reads a signed index, asks for consent to the permissions of each
  package, downloads the archives, and writes `flektor.lock`. `--offline` uses local sources only.
- The Host admits a sidecar through a `VerifiedPluginInstall` receipt that the plugin manager
  creates from the signed index, the archive digests, and the consent. See the
  [trust model](../security/plugin-trust-model.md).
- Of the 30 connector and provider crates, the release scope publishes 5 to crates.io:
  `flektor-connector-http`, `flektor-connector-s3`, `flektor-connector-decision-table`, and the HTTP
  and S3 providers.
- A Rust application can already link a connector with `HostComposition::install_connector` and
  `HostComposition::register_connector_provider`.
- The TypeScript SDK selects `http`, `cache`, `data-validation`, and `decision-table` by name. The
  other connectors need a component project and the release bundles.

## Goals

- Every first-party connector installs from crates.io and from npm with the same version as the SDK.
- After installation, no command and no Host start needs the network to obtain a connector.
- The Host keeps integrity checks, explicit permissions, egress enforcement, and, on Linux,
  `isolated` execution.
- Third-party and private plugins keep working.

## Non-goals

- New connectors or new operations.
- Changes to workflow semantics, operator identities, digests, or persisted execution formats.
- Loading a Rust crate into an already compiled binary.
- Publishing connectors to other registries, such as PyPI or Maven.

## Proposal

### 1. Crates

Publish the 30 crates: `flektor-connector-<name>` and `flektor-connector-<name>-provider`.

- A provider crate is both a library and a binary. The library implements the capability for
  in-process use. The binary `flektor-<name>-sidecar` serves the same provider as a separate
  process.
- Backends stay opt-in features, for example `sql-postgres` or `messaging-kafka`, so that a
  dependency does not pull native libraries that it does not use.
- Every provider exposes one constructor that takes the Host egress policy and secret resolver, and
  one `package()` function. Providers that the sidecar builds today from environment or private
  code move that code into the library.

```rust
let composition = HostComposition::stateless()
    .install_connector(flektor_connector_sql::package())
    .register_connector_provider(|context| SqlProvider::from_context(context));
```

`SqlProvider::from_context` is the proposed shape, not an existing function.

### 2. npm packages

For each connector, one package and one package per target that the catalog declares:

- `@flektor-io/connector-<name>`: metadata, permissions, and `optionalDependencies` on the target
  packages. No binary and no install script.
- `@flektor-io/connector-<name>-<target>`: the sidecar binary, the license, and the third-party
  notices, with `os`, `cpu`, and `libc` fields.

With the current catalog this is 15 plus 87, so 102 packages. Targets that a connector does not
support have no package, and the Host reports that with a stable error.

```sh
npm install @flektor-io/sdk @flektor-io/connector-sql
```

```ts
const app = await Flektor.create({ scope, connectors: ['sql'] });
```

`connectors` accepts every first-party name. The four names that ship inside the native runtime keep
working without an extra package.

### 3. Discovery and lock

The Host does not search the machine for plugins. It resolves a selected connector from, in order:

1. A path that the application or the component project declares.
2. The npm package that resolves from the application, for the current target.
3. For `flektorctl`, a sidecar in the same directory as `flektorctl`, which is where
   `cargo install` and a global npm install place binaries.

The package version must equal the SDK version. `flektor.lock` records the source, the package
name, the version, and the SHA-256 of the executable for each target. A later start with a different
digest fails.

### 4. Trust and permissions

The registries and the lock files of the package managers replace the signed index for first-party
connectors. The Host keeps these controls:

| Control | Today | Proposed |
| --- | --- | --- |
| Origin | Ed25519 signature of the index | Publication through OIDC trusted publishing, with npm provenance |
| Integrity | Archive and executable digests of the index | Registry integrity in the package lock file, and the executable digest in `flektor.lock` |
| Permissions | Consent at `components prepare` | The same consent, asked for the installed executable and stored per digest |
| Egress | Host authorization and address pinning | No change |
| Isolation | `isolated` on Linux from a verified receipt | The receipt is created from the lock digest and the consent |

This is weaker in one respect. Trust in a first-party connector moves from a key that the owner
controls to the accounts and the pipelines that can publish to two registries. The owner accepts
or rejects that trade before implementation.

A crate that an application links runs inside the application process. It has no sidecar isolation
and asks for no consent, exactly like any other dependency. The permissions of the connector stay
documented in the catalog.

A sidecar that serves its own provider receives secrets only as handles that the Host resolves for
that package. The design of that resolution is part of phase 2 and needs its own security review.

### 5. CLI and server

`flektorctl` and `flektor-server` link HTTP, S3, and Decision Table today, and keep doing so. Other
connectors run as sidecars:

```sh
cargo install flektor-connector-sql-provider --locked --features sql-postgres
npm install -g @flektor-io/connector-sql
```

`flektorctl components prepare` keeps its name. It asks for consent and writes the lock, and it no
longer downloads first-party archives.

### 6. Third-party and private plugins

The signed index, trust roots, mirrors, and `flektorctl plugins` stay for registries other than the
first-party one. Removing them is out of scope.

### 7. Release

- The first publication of each new crate and npm package is made by the owner with a token,
  because trusted publishing is configured on a package that already exists. Later releases use
  trusted publishing.
- crates.io limits how fast new crates can be created. The release plan publishes in dependency
  order, resumes after a rate limit, and records receipts. Ask crates.io for a higher limit before
  the first publication.
- The release fails when a crate, a connector package, or a target package of the catalog is
  missing.
- Each target package gets a size budget. Each published crate gets a public API baseline and a
  semver check.
- Connector SBOMs stay attached to the GitHub release.

## Migration

| Phase | Version | Content |
| --- | --- | --- |
| 1 | 0.1.x | Publish the crates of the current release scope. HTTP packages serve their own provider |
| 2 | 0.2.0 | Publish all crates and npm packages. The Host resolves them. The release bundles are deprecated but still published |
| 3 | 0.3.0 | Stop building first-party bundles and the first-party index |

- A project with a `flektor.lock` that names the release index keeps working in 0.2.x. `components
  prepare --update` rewrites it to the registry packages.
- The published first-party index expires. Keep renewing it for as long as a supported version
  reads it, or old projects cannot be prepared again. Installed and locked projects run offline.
- Archives of published releases are never deleted.

## Compatibility

- Adds public Rust crates and npm packages, a lock source kind, and new error codes. The component
  lock schema changes, so it gets a new schema version.
- `connectors` accepts more names. Existing values keep their meaning.
- No change to protobuf services, operator identities, or execution state.

## Alternatives

| Alternative | Why not |
| --- | --- |
| Keep the GitHub bundles only | Rust applications cannot link most providers, and installation stays separate from the package manager |
| crates.io only | JavaScript users have no way to install a connector |
| Both channels permanently | Two trust chains and two release paths to keep correct |
| One npm package per connector with all binaries | 15 packages instead of 102, but each install downloads six binaries, about 70 MB for DataFrame |
| Compile every provider into the native runtime | Exceeds the 20 MiB tarball limit and links drivers that most applications do not use |

## Acceptance criteria

- A Rust application that depends only on crates.io runs each connector in process, against the
  same service tests that the provider has today.
- A Bun project and a Node project run each connector from npm on each declared target.
- With the network disabled, both start from an existing lock file and a filled cache.
- A modified sidecar executable is rejected with a stable error.
- An `isolated` sidecar installed from npm passes the Linux cgroup and Landlock tests.
- `flektorctl` installed with Cargo or npm runs a connector that was installed the same way.
- The release fails when a package of the catalog is missing.

## Open questions

- Does the owner accept registry provenance instead of the owner-held signing key for first-party
  connectors? Without that, phase 2 ships the packages with the signed index inside each one.
- Are the npm names `@flektor-io/connector-*` final?
- How long is the deprecation window? This proposal says one minor version.
