# Contributing

Permanent documentation, source comments, non-contract error and log messages, and commit messages
are written in English. Preserve stable contract strings and fixtures when editing surrounding prose.

## Make your first contribution

Run the [order fulfillment scenarios](examples/order-fulfillment/README.md#run-the-scenarios-from-a-checkout).
If a command or expected result is unclear, improve the walkthrough and check that a new reader can
repeat the steps from the repository root.

This guide is the whole path for a routine change, whether you write it by hand or with a tool.
You need Git, the [development setup](docs/development/README.md) and a GitHub account. You do not
need GitHub CLI, any credential of this project or the contribution helper.

## Contribute from a fork

1. Fork the repository, clone your fork and run `./scripts/check.sh env` from the repository root. It
   reports the tools of every suite, so a missing one matters only if you run a suite that needs it.
2. Create one short-lived branch from `main` for one reviewable outcome:
   `git switch -c docs/order-walkthrough`.
3. Edit the owning component, add focused tests and update the relevant guide.
4. Run the first check of your change in the table below.
5. Stage the intended paths and commit with a sign-off:
   `git commit -s -m "docs(examples): clarify order walkthrough"`.
6. Run the checks required before a pull request, push the branch to your fork and open a pull
   request against `main` with the repository template.

A maintainer reviews and merges. Ordinary fixes, documentation and established extension patterns
can go straight to a pull request. Open an issue first for a new operator or connector, or to
coordinate work across owners. Open an issue with a proposal before a breaking change, a new protocol, a material
architecture decision or a change to execution, persistence or replay semantics.

## Checks

| Change | First local check | Before the pull request | Merge gate |
| --- | --- | --- | --- |
| Documentation | `./scripts/check.sh docs` | The same | Required checks of the PR |
| One Rust package | `./scripts/check.sh fast <package>`, then a focused test | `./scripts/check.sh affected <package>` | Full suite |
| Several Rust packages | `./scripts/check.sh plan` | `./scripts/check.sh affected <package>...` | Full suite |
| TypeScript | [Prepare the checkout](docs/development/contributor-path.md#prepare-a-typescript-change), then `bun run test` in `sdk/typescript` | `bun run check` in `sdk/typescript` | SDK quality checks |
| Scripts or repository policy | `./scripts/check.sh scripts` | The same | Repository policy check |

`./scripts/check.sh auto` picks the checks for you. It compares your branch with `origin/main`
(`--base` changes that), including staged, unstaged and untracked files, runs the union of what every
changed path needs and writes the evidence: revision, tree digest, commands, outcomes and test
counts. Global or unknown paths select the full suite. `--plan` only shows the selection, and
`--show` tells whether the last receipt is stale.

The full suite is `./scripts/check.sh`. A change also needs `./scripts/check.sh security-static` and
the `api`, `contracts`, `dependencies`, `generated` or `msrv` suite that matches what it touches.
These are obligations of the merge: run them locally, or let the CI run of the pull request supply
the evidence. CI selects its jobs from the changed paths and does not run `security-static`, so run
that one yourself. Name every check you could not run in the pull request. A skipped or pending
check is not a pass. `fast` only compiles, so it runs zero tests.

### What CI runs and when

- Open a pull request as a draft while you iterate. A draft runs the guards and the Rust checks and
  tests. Mark it ready for review to run the remaining Rust lanes and the SDK jobs. The
  `full-suite` label runs them from the next push of a draft.
- A pull request compiles at the MSRV without running its tests, and tests the TypeScript SDK with
  the current tool versions. The nightly run on `main` adds the MSRV tests, coverage, quickstarts,
  artifact sizes, the Alpine smokes and the minimum tool versions. Read its result after a merge and
  before a release. The `full-suite` label runs those jobs on the pull request. The exhaustive
  SDK feature matrix also runs on changes to the SDK, loopback, Cargo manifests or toolchain
  when the PR selects full Rust validation. Other full-suite Rust jobs check SDK product profiles.
- A change to scripts or workflows runs the repository policy check. Local `auto` and Rust CI
  use the same Cargo selection, including the full-suite fallback for build and validation inputs.
  Test-only tooling changes do not select Rust packages.
- CodeQL analyzes Rust on `main` and weekly, and the other languages on every pull request.

## Merging

Maintainers prefer a squash merge for a focused pull request, with a reviewed conventional title as
the subject. Keep a `Signed-off-by` trailer matching the author of the squash commit and every
`Co-authored-by` trailer in its message. Use a merge commit when squashing would lose attribution,
for example when several authors signed separate commits.

## Branches, commits and authorship

- Name a branch `type/slug`, with an optional issue number in the slug: `fix/120-timer-drift`. The
  types are `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `ci`, `build`, `chore` and `rfc`.
- Sign each commit with `git commit -s` and use the format `type(scope): summary`, with a subject of
  at most 72 characters. The types are those of a branch except `rfc`.
- Each commit must include a `Signed-off-by` trailer that matches its author or committer. It
  records acceptance of the [Developer Certificate of Origin](https://developercertificate.org/).
  Never sign on another person's behalf. If you forgot it, run
  `git commit --amend -s --no-edit`, or `git rebase --signoff main` for an unshared branch.
- Keep legitimate authors and human co-authors, provenance and required disclosures.
- Do not credit an assistant as author, co-author or committer. Do not add assistant signatures,
  session links or generated-by footers to branches, commits, titles, descriptions or comments.
  Naming a model or vendor in technical prose is fine. Check what your tools and hooks append.
- An assistant may sign off only when the responsible person delegated it for work they are
  entitled to submit. If authority or provenance is unclear, leave the diff for review.

Check the history before you push:

```sh
python3 scripts/internal/check_dco.py --base origin/main --head HEAD
python3 scripts/internal/check_commit_messages.py --base origin/main --head HEAD
```

Every pull request also gets the advisory `Contribution policy` check, which warns about these
rules on the branch, actor, title, description and commits, including edits. It does not block a
merge and cannot prevent the first publication, so check before you publish. Branch names of pull
requests opened before 2026-12-28 are only noted, and verified maintenance bots may keep their own.
To correct a finding, edit the title or description. For a published branch or commit, do not
rewrite shared history: open a replacement pull request or ask a maintainer.

The optional [contribution helper](scripts/README.md#autonomous-contributions) applies these rules
before it commits, pushes or opens a pull request. Contributions are distributed under the
MIT License; the repository does not require a CLA. Report vulnerabilities privately through
[`SECURITY.md`](SECURITY.md).

## Language and code

Permanent documentation, source comments, non-contract error and log messages, and commit messages
are written in English. Preserve stable contract strings and fixtures when editing surrounding prose.
Before changing module boundaries, contracts or implementation behavior, read the
[ownership and implementation rules](docs/development/contributor-path.md). For a change across
several owners, follow the [integration checklist](docs/development/integration.md).

The connector growth policy is enforced by `scripts/internal/check_connector_growth.py`.
Approved exceptions in `scripts/internal/connector-growth-exceptions.json` require maintainer review.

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
