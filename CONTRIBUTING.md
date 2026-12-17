# Contributing

Thanks for helping improve Flektor. This guide covers ownership, implementation, validation, and
review expectations.

For the shortest route through setup, ownership, and local validation, start with the
[contributor path](docs/development/contributor-path.md).

Permanent documentation, source comments, non-contract error and log messages, and commit messages
are written in English. Preserve stable contract strings and fixtures when editing surrounding prose.

## Contribute from a fork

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

## Ownership map

| Change | Owner |
| --- | --- |
| Workflow identity, state, validation, errors, and replay | `engine/domain`, `engine/application`, or `engine/runtime` |
| Expressions and deterministic evaluation | `engine/expressions` |
| Ports and integration abstractions | `engine/ports` |
| Host lifecycle, protocol, and worker streams | `hosting` and `transport` |
| External I/O for a connector | `connectors/<id>/provider` |
| Plugin contract, runtime, hosting, and package management | `plugins/` |
| Rust SDK composition and published API | `sdk/rust/` and its private source owners |
| TypeScript SDK | `sdk/typescript/` |
| Versioned wire schemas and fixtures | `contracts/1.0.0/` and their declared source owners |
| CLI and local operations | `apps/cli/` |
| Build, generated artifacts, and validation | `scripts/` |

Core does not depend on connectors. Connectors do not depend on core implementation crates or on
one another. A private crate's public item may still be a cross-crate contract; review its consumers
before moving or renaming it.

The `connector growth` policy is enforced by `scripts/internal/check_connector_growth.py`; its
approved exceptions live in `scripts/internal/connector-growth-exceptions.json` and require
maintainer review.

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

During Rust iteration, use `./scripts/check.sh fast <package>` and the focused test for the owning
crate. For a scoped local CI run, use `./scripts/check.sh affected [--docs] <package>...`.
Unknown or global changes require the complete suite.
Use [`./scripts/check.sh plan`](scripts/README.md#advisory-change-plan) for an advisory owner,
compiling-owner, risk, and validation-tier explanation. Follow the
[component development loops](docs/development/component-loops.md) for package-specific commands;
the planner does not run checks or relax validation requirements.

Before submitting, run:

```sh
./scripts/check.sh
```

Also run `./scripts/check.sh api`, `contracts`, `dependencies`, `msrv`, or `generated` when the
change affects those surfaces. Run `./scripts/check.sh docs` after changing permanent Markdown.
Run `git diff --check` and inspect the final diff. The final report states: the head SHA and the
`tree_digest` from `./scripts/check.sh evidence`; the changed paths and, from
`./scripts/check.sh plan`, their owners and compiling owners; every command actually run with its
result (passed, failed, blocked) and, for test commands, the number of tests that ran; checks that
could not run and why; and which evidence is deferred to CI for this exact SHA. A queued, stale or
skipped CI run is "pending", never "passed". A test command that ran zero tests is not coverage.

Use `cargo fmt` for Rust formatting. Put unit tests beside their implementation and cross-module or
public-contract tests in the owning crate's `tests/` directory. Use `apps/playground` only for
cross-layer scenarios.

## Pull requests

Use the repository pull-request template. State the behavior change, affected owners and contracts,
documentation changes, validation commands, and any known limitation. Permanent documentation,
source comments, non-contract errors and logs, and commit messages are written in English. Preserve
stable contract strings and fixtures when editing surrounding prose.

Rust CI uses `scripts/internal/ci_affected.py` to select a package's reverse-dependency closure.
Global or unknown paths run the complete suite. SDK checks are defined in
`.github/workflows/sdk-quality.yml`; their supported tool versions live in
[`sdk/metadata/ci/ci-matrix.json`](sdk/metadata/ci/ci-matrix.json).
