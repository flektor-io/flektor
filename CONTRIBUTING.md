# Contributing

Permanent documentation, source comments, non-contract error and log messages, and commit messages
are written in English. Preserve stable contract strings and fixtures when editing surrounding prose.

## Make your first contribution

Run the [order fulfillment scenarios](examples/order-fulfillment/README.md#run-the-scenarios-from-a-checkout).
If a command or expected result is unclear, improve the walkthrough and check that a new reader can
repeat the steps from the repository root.

1. Fork and clone Flektor. Follow the [development setup](docs/development/README.md), then run
   `./scripts/check.sh env` from the repository root.
2. Create a branch from `main` with `git switch -c docs/order-walkthrough`. Edit the
   [walkthrough](examples/order-fulfillment/README.md) where you found the issue.
3. Run `./scripts/check.sh docs` and record the example commands you verified.
4. Commit with `git commit -s -m "docs(examples): clarify order walkthrough"`. Push to your fork
   and open a pull request against `main` using the repository template.

In the PR, say where you got stuck, what the edit clarifies, and which checks ran. For changes to
code or contracts, use the [contributor path](docs/development/contributor-path.md) to find the
owning package and select its checks.

## Contribute from a fork

Use a short-lived branch from `main` for one change, and target `main`. For a change across
several owners, follow the [integration checklist](docs/development/integration.md).

1. Fork the repository and create a branch for one focused change.
2. Make the change in the owning crate or package, with tests and documentation where needed.
3. Run `./scripts/check.sh`, `./scripts/check.sh security-static`, and the relevant API, contract,
   dependency, generated-file, or MSRV checks.
4. Sign each commit with `git commit -s` and use the format `type(scope): summary`.
5. Open a pull request with the repository template. Describe behavior, affected owners and
   contracts, compatibility rules, validation, and known limits.

Each commit must include a `Signed-off-by` trailer; `git commit -s` creates it and records acceptance
of the Developer Certificate of Origin (DCO). Contributions are distributed under the MIT License;
the repository does not require a CLA. Report vulnerabilities privately through
[`SECURITY.md`](SECURITY.md).

## Conduct and maintainer responsibilities

The [code of conduct](CODE_OF_CONDUCT.md) applies to every project space.

Flektor has one maintainer, who handles triage, review, security reports, conduct reports, and releases.
Replies are best effort except for the times in [`SECURITY.md`](SECURITY.md). Use the issue forms for
bug reports and feature requests. GitHub Discussions stay off until a moderator accepts that work.

## Before changing code

1. Read [AGENTS.md](AGENTS.md) and the nearest crate or package README.
2. Read [ARCHITECTURE.md](ARCHITECTURE.md) before changing module boundaries, workflow semantics,
   persistence, scheduling, protocols, or SDK composition.
3. Read the relevant compatibility section in
   [feature 24](docs/features/24-versioning-compatibility-and-contracts.md) before changing a
   published API, feature flag, serialized type, digest, protobuf, WIT interface, C ABI, or
   generated SDK artifact. The [versioning policy](docs/reference/versioning-policy.md) defines the release
   compatibility rules.
4. Identify the owner and dependency direction before editing. Keep changes in that owner and
   update its tests and user-facing documentation.

## Find the owner

Use the [workspace map](AGENTS.md#workspace-map) to find the package, then follow its README
for source locations and focused checks. The dependency rules are in
[Architecture](ARCHITECTURE.md#module-boundaries).

The connector growth policy is enforced by `scripts/internal/check_connector_growth.py`.
Approved exceptions in `scripts/internal/connector-growth-exceptions.json` require maintainer review.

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
- Do not hand-edit generated files. Follow the source and regeneration map in
  [scripts/README.md](scripts/README.md).

## Validation

Follow the [contributor path](docs/development/contributor-path.md) for the local validation
loop, [component development loops](docs/development/component-loops.md) for focused commands,
and [AGENTS.md](AGENTS.md#validation) for complete checks and reporting.

Use `cargo fmt` for Rust formatting. Put unit tests beside their implementation and cross-module or
public-contract tests in the owning crate's `tests/` directory. Use `apps/playground` only for
cross-layer scenarios.

## Pull requests

Use the [pull request template](.github/PULL_REQUEST_TEMPLATE.md). State the behavior change,
affected owners and contracts, documentation changes, validation commands, and any known limitation.

Rust CI uses `scripts/internal/ci_affected.py` to select a package's reverse-dependency closure.
Global or unknown paths run the complete suite. SDK checks are defined in
`.github/workflows/sdk-quality.yml`; their supported tool versions live in
[`sdk/metadata/ci/ci-matrix.json`](sdk/metadata/ci/ci-matrix.json).
