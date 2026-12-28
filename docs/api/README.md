# SDK API reference

The release workflow builds the Rust and TypeScript API references from their published packages.
The site is not published yet; [release availability](../reference/release-availability.md) records
when it is. A release puts the current version under `latest/` and under its own directory, at
`https://flektor-io.github.io/flektor/`.

- [Rust SDK](../../sdk/rust/src/README.md)
- [TypeScript SDK](../../sdk/typescript/README.md)

The TypeScript reference covers every published entry point. `bun run check:api-reference` in
`sdk/typescript` fails when a public signature uses a type that the reference does not describe.

Build a local preview with `python3 scripts/internal/build_api_reference.py --version X.Y.Z`.
A local or manual build is a preview and says so on every index page. Only the release workflow passes
`--release` and deploys to GitHub Pages.
