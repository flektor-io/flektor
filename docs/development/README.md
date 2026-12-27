# Development

Flektor is a Rust workspace with Rust and TypeScript SDKs. The repository scripts require Python
3.11 or newer and PyYAML 6.0.3. Run `./scripts/check.sh env` to see which checks the installed
tools can run; it reports missing tools and does not install them.
The [contributor path](contributor-path.md) lists the five first-feedback commands and the three
repository documents to read before changing a package.

The [Dev Container](../../.devcontainer/devcontainer.json) installs the pinned Rust toolchains,
Python, C, Node, Bun, Go-based repository tools, protocol tools, and release-check utilities. Its
post-create command fetches locked Rust dependencies and checks the environment. The manually
started `Reproducible devcontainer` workflow builds the container and runs the environment and stable
suites.

## Build output and disk use

Keep one warm Cargo target per active checkout. Use named, time-bounded target directories for
benchmarks and measurement sessions; do not create one target directory per prompt. Run
`./scripts/check.sh disk` to inspect target roots, retained bytes, and free space. Do not run
`cargo clean` automatically at the end of a task. Before an intentional cleanup, inspect
`cargo clean --dry-run` and use a narrow package, profile, target, or `--target-dir` scope. Report
the target directories created and their approximate final sizes, and retain measurement evidence
outside disposable build caches.

DEV-00 registers its dedicated measurement scratch tree at startup and records success or failure
when the run exits. The PERF-10 and PERF-11 container runners register each report before writing it.
Use `./scripts/check.sh disk --clean-preview` to inspect expired, registered scratch and
`./scripts/check.sh disk --clean-apply --yes` to revalidate and remove only the previewed paths.
Cleanup defaults to `<repo>/target/scratch`; set `FLEKTOR_SCRATCH_ROOT` to an absolute dedicated
scratch root to include targets stored elsewhere. Finished scratch expires after 7 days and reports
after 30 days. Retained, active, unregistered, linked, or uncertain paths require human review.

## Concurrent agents and builds

Keep one warm Cargo target per active checkout. Never run two Cargo commands concurrently when they
mutate the same source or generated output. Give separate worktrees their own target directories. A cache hit reuses compilation output.
Run the relevant test to obtain evidence. A plan from a different `tree_digest` is stale.

## Validation by change area

For package owners, first-feedback commands, and integration evidence, see the
[component development loops](component-loops.md). To explain the current worktree selection, run
`./scripts/check.sh plan`; the output is advisory and never runs checks.

| Change area | Local validation |
| --- | --- |
| Rust crate | `./scripts/check.sh fast <package>`, then a focused Cargo test; finish with `./scripts/check.sh` |
| Rust SDK public API | `./scripts/check.sh api`, then `./scripts/check.sh semver` |
| TypeScript SDK | `cd sdk/typescript && bun install --frozen-lockfile && bun run check` |
| Plugin or connector | `./scripts/check.sh plugins` or `./scripts/check.sh fast <package>`, then focused tests |
| Schema or protobuf | `./scripts/check.sh contracts` |
| Generated output | `./scripts/check.sh generated` |
| CLI behavior or generated help | `./scripts/check.sh fast flektor-app-cli`, then `./scripts/check.sh cli-docs` |
| Permanent documentation | `./scripts/check.sh docs` |
| Repository scripts or policy | `./scripts/check.sh scripts` |

The `fast` suite checks only the selected package library; it does not compile tests, examples, or
integration targets. Run the focused tests after it. Finish implementation work with the complete
`./scripts/check.sh` suite. Review generated diffs before committing.

Workspace tests use one test thread by default. The stable suite runs `flektor-contracts` separately
with four test threads by default; its 1,551-test all-features suite passed 20/20 runs at that
setting. Set `FLEKTOR_HOST_API_TEST_THREADS` to override that package. `FLEKTOR_TEST_THREADS`
controls the rest of the workspace and also overrides the Host API default unless the package
setting is provided. Increase either value only when local resources allow parallel test processes.

## Platforms

- Linux is the CI reference platform. The C ABI check needs a C11 compiler; the Wasm build also
  needs Clang and the `wasm32-unknown-unknown` target.
- On macOS, install Xcode Command Line Tools for `cc` and `clang`. Loopback checks need permission
  to bind local sockets.
- Windows development and checks run through WSL2. Keep Git, Rust, Python, Docker, and SDK tools in
  the same WSL2 environment.
- Dev Containers require Docker or a compatible container runtime. Run repository commands from
  `/workspace` so generators resolve the same relative paths as CI.
