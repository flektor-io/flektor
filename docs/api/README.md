# SDK API reference

The release workflow builds the Rust and TypeScript API references from their published packages.
The hosted site contains the current release under `latest/` and its versioned directory.

- [Latest API reference](https://flektor-io.github.io/flektor/latest/)
- [Rust SDK](../../sdk/rust/src/README.md)
- [TypeScript SDK](../../sdk/typescript/README.md)

Build a local preview with `python3 scripts/internal/build_api_reference.py --version X.Y.Z`.
Manual workflow runs upload a preview artifact. Only release events deploy to GitHub Pages.
