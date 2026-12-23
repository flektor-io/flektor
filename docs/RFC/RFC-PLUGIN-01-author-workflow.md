# RFC PLUGIN-01 · Give plugin authors a reproducible local workflow

**Implemented · P2 · CLI and Plugin SDK maintainers**

## Context and problem

A Flektor connector describes operators and effects. Its provider implements external
behavior. The [minimal Rust example](../../examples/connectors/minimal-rust/README.md)
and [author guide](../guides/write-a-connector.md) show typed schemas and handlers.
The [CLI reference](../reference/cli.md) lists plugin list, inspect, install and run.
Those commands do not provide an end-to-end authoring scaffold. Installation and
activation are separate. A local unverified package has no verified registry receipt.

## Starting point and prerequisites

**First task** — Build the minimal connector outside the repository.

- Use the supported extension levels and trust requirements from [PLUGIN-03](RFC-PLUGIN-03-extension-levels.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Run the example in a clean consumer and inventory the minimum files for a typed
   local handler versus a distributable sidecar. Verify actual package availability
   before generating dependency versions. Offer an explicit local development source
   for unpublished packages without encoding a maintainer's filesystem paths.
2. Propose CLI init, test, validate and package commands in that order. Treat these
   names as candidates. Start with a deterministic echo operator, least permissions,
   a manifest, success and invalid-input fixtures and a runnable example. Reject unsafe
   output paths and overwrites. Generate no secrets or implicit registry configuration.
3. Share descriptor, schema and digest checks with the actual package owners. Produce
   deterministic diagnostics and a machine-readable result. Smoke-test with the existing
   local runner. Preserve permission-hash consent and provenance labels.
4. Evaluate dev and build conveniences only after the clean workflow works. Keep
   signing and external publication separate from local packaging.

## Acceptance criteria

Test from an empty directory, rerun on existing files, use a path containing spaces
and verify operation identity, validation failure, cancellation, redaction and cleanup.
Inspect and run the built archive independently of its source. Test tampered input
rejection and unavailable target errors. Existing CLI commands and output stay stable.

## Scope and rollback

Deliver the example and validator independently. Disable the new scaffold if it
depends on private checkout files. No command may silently install, execute generated
code during creation or publish user content.

## Verification and handoff

Run `bash ./scripts/check.sh fast flektor-app-cli`, focused CLI tests and a clean
consumer run. For help or generated reference changes regenerate from the owner
and run the generated suite.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.


## Implementation record

### Result

`flektorctl plugin` has four new commands for a connector project: `init`, `test`, `validate`, and
`package`. They work on local files and need no context or organization. The
[author guide](../guides/write-a-connector.md#package-it-as-a-separate-process) describes them.

- `init` writes an echo operator, two fixtures, and a manifest that asks for no permission. It never
  writes into a directory that contains files and never runs code. `--sdk-source` selects a checkout
  while the packages are unpublished; the project contains no path unless the author asks for it.
- `test` and `plugin run` share one session with the sidecar. `validate` and `package` use the manifest
  builder, descriptor digest, and permission hash of the Host.
- `PluginPackageManifest::encode_tar_zst` writes the archive that the installer reads. Equal inputs
  produce equal bytes. `ComponentBootstrap::host_target` is now public.
- A failed check prints a JSON report with a stable code. The report names failed fixtures, not values.

The package identity, permission consent, and unsigned label of an installed package did not change.
Dev and build conveniences were not added: `cargo build` is enough for the tested workflow.

### Defects found

- `flektorctl plugin run` could not run a package built with `SidecarLauncher::run_package_sidecar`.
  It started the process with another plugin id, which `Describe` returns as the package id, and did
  not pass the package version.
- On Windows a sidecar could not listen. The supervisor clears the environment, and the Windows socket
  provider needs `SystemRoot`. The supervisor now passes that one variable.

### Evidence

| Check | Windows | Linux |
| --- | --- | --- |
| `cargo test -p flektor-app-cli --test plugin_author -- --include-ignored` | 4 passed | 4 passed |
| Archive and environment unit tests of `flektor-host` | 2 passed | Archive test in the library suite |
| Install and run of the built archive | Not automated | Passed in the test above |

The complete test builds a created project in release mode from a directory with a space in its name.
It is ignored by default because it compiles the SDK. On Windows, installing a native package without a
signature asks a person to accept that the process is not isolated, so the test does not install there.

Not covered: cancellation of a running fixture, and other targets than Windows and Linux x64.
