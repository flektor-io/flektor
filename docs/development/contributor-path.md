# Contributor path

Use this short path to find the owner, make a focused change, and choose the right local check.

## Set up

Install the Rust toolchain pinned in [`rust-toolchain.toml`](../../rust-toolchain.toml), Python 3.15 or
newer, and PyYAML 6.0.4. From the repository root, check which repository tools are available:

```sh
./scripts/check.sh env
```

The Dev Container installs the supported toolchain and tools. See the
[development guide](README.md) for platform-specific setup and local prerequisites.

## Find the owner

Read these three documents before editing:

1. [`AGENTS.md`](../../AGENTS.md) identifies the owning package and working rules.
2. [`ARCHITECTURE.md`](../../ARCHITECTURE.md) defines package boundaries and dependency direction.
3. The nearest owner `README.md` describes its source, validation, and generated-file inputs.

Keep the change in the owner. Preserve contracts and update the nearest current guide when behavior
changes. Do not edit generated output by hand; use the source and generation command listed in the
owner README or [scripts guide](../../scripts/README.md).
For concurrent work, review the [worktree and output guidance](concurrent-worktrees.md).

## Before changing code

1. Read [ARCHITECTURE.md](../../ARCHITECTURE.md#module-boundaries) before changing module
   boundaries, workflow semantics, persistence, scheduling, protocols, or SDK composition.
2. Read [feature 24](../features/24-versioning-compatibility-and-contracts.md) before changing a
   published API, feature flag, serialized type, digest, protobuf, WIT interface, C ABI, or
   generated SDK artifact. The [versioning policy](../reference/versioning-policy.md) defines the
   release compatibility rules.
3. Use the [workspace map](../../AGENTS.md#workspace-map) to identify the owner and dependency
   direction. Keep changes in that owner and update its tests and user-facing documentation.

## Implementation rules

- Put each invariant in its owning domain type and reuse its constructors and validators.
- Keep typed errors internally. Convert them to strings, status codes, or JSON only at an external
  boundary, preserving stable codes and classifications.
- Do not add a dependency, allocation, clone, `Arc`, `Box`, lock, or dynamic dispatch without a
  concrete ownership, concurrency, or performance reason.
- Preserve cancellation, deadlines, backpressure, idempotency, fencing, and deterministic replay.
- Keep production `unsafe` code within the reviewed FFI and Linux sandbox owners. Document pointer
  ownership, lifetime, nullability, panic containment, and the matching free function at FFI
  boundaries.
- Put a local `// SAFETY:` comment immediately before every unsafe block in those owners. This is a
  required exception to the concise-comment policy: name the invariant that makes the specific
  operation safe, even when its surrounding function already has a `# Safety` section.
- Use `cargo fmt`. Put unit tests beside their implementation and cross-module or public-contract
  tests in the owning crate's `tests/` directory. Use `apps/playground` only for cross-layer
  scenarios.
- Do not hand-edit generated files. Follow the source and regeneration map in
  [scripts/README.md](../../scripts/README.md).

Rust CI uses `scripts/internal/ci_affected.py` to select a package's reverse-dependency closure.
Global or unknown paths run the complete suite. SDK checks are defined in
`.github/workflows/sdk-quality.yml`; their supported tool versions live in
[`sdk/metadata/ci/ci-matrix.json`](../../sdk/metadata/ci/ci-matrix.json).

## Contribute one change

Follow the [contribution guide](../../CONTRIBUTING.md). It owns the branch, commit, authorship and
pull request steps, and the table of checks. On Windows, run the scripts in Git Bash and keep the
line endings from `.gitattributes`. TypeScript development needs Bun, and Node.js when the change
affects the installed package, because CI tests both.

## Prepare a TypeScript change

The TypeScript SDK builds Rust and protocol sources, so Bun alone is not enough. Install rustup, `protoc`
with its well-known `.proto` files, Bun 1.4 or newer and Node.js 22.13 or newer. CI also tests the installed
package with Node.js. From the repository root, on Linux x64:

```sh
scripts/toolchain/install_wasm_bindgen.sh
scripts/toolchain/install_binaryen.sh
export PATH="$PWD/.tools/wasm-bindgen-0.2.130:$PWD/.tools/binaryen-133/bin:$PATH"
cd sdk/typescript
bun install
bun run generate:wasm
bun run generate:wasm-kernel
bun run test
```

`bun run check` also builds Rust with `--offline`, so run `cargo fetch --locked` once before it.

On other systems, install `wasm-bindgen-cli` 0.2.130 with
`cargo install wasm-bindgen-cli --version 0.2.130 --locked`; the Binaryen script also supports Linux and
macOS on Arm64, and Windows x64 from Git Bash. The first run compiles the native bridge and needs several gigabytes of disk space. Without
`protoc`, `bun run test` stops with no message after the contract generation.

## Use five commands

Run these from the repository root:

```sh
./scripts/check.sh env
./scripts/check.sh fast <package>
./scripts/check.sh affected [--docs] <package>...
./scripts/check.sh plan
./scripts/check.sh docs
```

`./scripts/check.sh auto` selects and runs the checks of the current branch and records them.

`env` reports missing local tools. `fast` gives first feedback for one package library; it does not
compile tests. Run that package's focused tests after `fast`. `affected` checks selected packages
and reverse dependents. `plan` explains owners and validation tiers without executing checks. `docs`
checks permanent Markdown, links, and Rust documentation snippets after documentation changes.

The merge needs `./scripts/check.sh`, run locally or by CI. Add `api`, `contracts`, `dependencies`,
`generated`, `msrv`, or a special suite when the changed contracts or owning contract require it.
