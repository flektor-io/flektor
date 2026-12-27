# Testing and validation

Validation follows package ownership. Unit tests live beside the implementation. Integration and
public-contract tests live in the owning package's `tests/` directory. Use `apps/playground` only
for scenarios that cross workspace layers.

## Testing workflows with the SDK

Both SDKs expose an opt-in `TestSession` that runs workflows through the engine with volatile ports,
a manual clock, and scripted handlers for selected operations. Built-in workflow operators,
planning, retries, compensation, control flow, and execution traces come from the runtime. Advance
the clock to the next scheduled timer to test delays and retry backoff without wall-clock sleeps.

The Rust API is available with the `testing` feature. TypeScript imports it from
`@flektor-io/sdk/testing`; the first use needs the packaged native Core bridge unless its verified
assets are already cached or staged in the configured asset directory. The executable quickstart
examples cover a five-second delay, a mocked connector, retry trace entries, and compensation:
[`examples/quickstart/rust/tests/workflow_testing.rs`](../../examples/quickstart/rust/tests/workflow_testing.rs)
and [`examples/quickstart/typescript/src/testing.test.js`](../../examples/quickstart/typescript/src/testing.test.js).
Rust's test-session driver runs on the caller's Tokio runtime. The quickstart
compiles its dependencies with `opt-level = 1` and its tests pass with the default 2 MiB test thread
stack. A project with unoptimized dependencies is close to that limit; set `RUST_MIN_STACK=4194304`
if a test overflows its stack.

The Rust `testing` feature also exports `FaultInjector` with `FaultBarrier` and `FaultAction` to fail
or park a store operation at a commit, offload, promote, flow-control release, or purge barrier. A
thread held by a `Park` barrier is released only by `release_parked()`, which releases every parked
thread, or by `clear()`, which also disarms every barrier; a bare `Thread::unpark` does not release
it. Arming a `Park` barrier again closes the release, so arm the next one only after the released
threads have left their barriers.

These sessions are isolated and non-durable. A passing test does not prove process recovery,
PostgreSQL persistence, or a provider's external idempotency behavior. Use the durable Host and
provider contract suites for those claims. Rust applications need the opt-in `code` feature for Code
workflows. TypeScript callbacks run in the test process through the local Code activation bridge;
Graph execution, replay, persistence, and manual time remain owned by the native runtime.

## Rust changes

During iteration, check the owning package and run the focused test:

```sh
./scripts/check.sh fast flektor-runtime
cargo test -p flektor-runtime --locked <test-filter>
```

For a scoped change, run `./scripts/check.sh affected <package>...`. The selector uses the Cargo
reverse-dependency graph. Global or unknown changes require the full suite.

Before finishing, run:

```sh
./scripts/check.sh
```

This checks formatting, architecture, compilation, Clippy, tests, documentation, SDK features, and
the Wasm binding. Also run `api`, `contracts`, `dependencies`, `generated`, or `msrv` when the
change affects those surfaces.

## TypeScript and contracts

Use the pinned Bun version from `sdk/metadata/ci/ci-matrix.json`:

```sh
cd sdk/typescript
bun install --frozen-lockfile
bun run check
```

Rust and TypeScript consumers share versioned fixtures under `contracts/1.0.0/`. Update the source
contract first, regenerate checked-in artifacts with `./scripts/sync_generated.sh --write`, and
run `./scripts/check.sh contracts`.

## Fuzzing external decoders

Fuzz targets live in `fuzz/fuzz_targets/`. The manually started `Fuzzing` workflow runs each target
against its seed corpus and time limit; see the
[control cadence](../../.github/WORKFLOWS.md#control-cadence) for what runs periodically. To run one target locally, use `cargo +nightly fuzz run <target>`
from `fuzz/`. Minimize a failure with `cargo +nightly fuzz tmin <target> <artifact>` and add the
regression case under `fuzz/regressions/<target>/`. Targets reject oversized input before decode
and compile behind fuzz-only configuration or test modules.

## Repository tooling and documentation

Use `./scripts/check.sh scripts` for repository automation and `./scripts/check.sh docs` after
editing permanent Markdown. The root [agent guide](../../AGENTS.md) describes architecture owners,
dependency direction, and the required checks.
