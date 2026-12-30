# RFC 0011: Publish the CLI on crates.io and npm

- **Status:** Draft
- **Target:** 0.2.0
- **Depends on:** None. Parity of `flektor-server` configuration belongs to
  [RFC 0001](0001-adapter-exposure-model.md).

## Summary

Installing one package from crates.io or npm is enough to run `flektorctl` in a terminal. No
source checkout, manual download, or other setup.

## Current state

Read from the source on 2026-12-30.

- `apps/cli` is the package `flektor-app-cli` with `publish = false`. It builds `flektorctl`,
  `flektor-server`, `flektor-sdk-gateway`, and `flektor-conformance-host`.
- Releases ship `flektorctl` only as archives attached to the GitHub release.
- Four dependencies are not published, so the crate cannot be published as it is:
  `flektor-connector-http-provider`, `flektor-connector-s3-provider`,
  `flektor-connector-decision-table`, and `flektor-infrastructure-identity-oidc`.
- `@flektor-io/sdk` already installs a `flektor` command that prepares runtime payloads. It is not
  the operations CLI.

## Proposal

### 1. crates.io: `flektor-cli`

Rename the package to `flektor-cli`. Installing it provides the `flektorctl` command.

```sh
cargo install flektor-cli --locked
```

`flektor-server` sits behind a `server` feature. The SDK gateway and the conformance host are test
tools and move to an unpublished package.

### 2. Unpublished dependencies

| Option | Effect |
| --- | --- |
| Publish the four crates | Simple. Each becomes a public API with a baseline and semver |
| Make the commands that need them optional features | A smaller public surface, but Cargo still requires every optional dependency to be published |
| Move the needed code behind a published crate | Fewer public crates, more refactoring |

Recommendation: publish the four crates, and document them as support crates of the CLI and the
Host.

### 3. npm: `@flektor-io/cli`

- `@flektor-io/cli-<target>` packages carry the binary for each of the six released targets, as the
  runtime packages of the SDK do.
- `@flektor-io/cli` declares them as optional dependencies and installs a `flektorctl` command.

```sh
npm install -g @flektor-io/cli
flektorctl --help
```

A project install also works, with `npx flektorctl`.

The command starts the native binary of the platform and passes arguments, standard streams, and
the exit code through unchanged. No build step or network access runs after installation.

### 4. Release

- Add `flektor-cli`, the support crates, and the npm packages to the release scope, the publication
  plan, and the receipts.
- Publish platform packages before `@flektor-io/cli`, and crates in dependency order.
- Set a size budget for the platform packages and measure them.

## Out of scope

- A programmatic library API in Rust or TypeScript. The existing library exports of the crate are
  not a compatibility promise, and the crate documentation says so.
- A container image for `flektor-server`.
- Package managers such as Homebrew or apt.

## Acceptance criteria

- `cargo install flektor-cli --locked` on a clean machine leaves `flektorctl` on the `PATH`.
- `npm install -g @flektor-io/cli` leaves `flektorctl` on the `PATH`, on the six targets, with
  Node and Bun.
- The release fails when a platform package or a support crate is missing.

## Open questions

- Is `flektor-server` published in the same release, or does it stay source-only?
- Are the names `flektor-cli` and `@flektor-io/cli` available in both registries?
