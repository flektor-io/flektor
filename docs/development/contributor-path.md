# Contributor path

Use this short path to find the owner, make a focused change, and choose the right local check.

## Set up

Install the Rust toolchain pinned in [`rust-toolchain.toml`](../../rust-toolchain.toml), Python 3.11 or
newer, and PyYAML 6.0.3. From the repository root, check which repository tools are available:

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

## Contribute one change

1. Fork the repository and clone your fork. You need no credential of this project.
2. Create a branch from `main`: `git switch -c fix-timer-typo`.
3. Make one change and run the checks of its row below.
4. Commit with a sign-off: `git commit -s -m "docs(timer): correct the retry example"`.
5. Push the branch to your fork and open a pull request to `main`.

The sign-off accepts the [Developer Certificate of Origin](https://developercertificate.org/). It must have
the name and address of the author. If you forgot it, run `git commit --amend -s --no-edit` for the last
commit, or `git rebase --signoff main` for a branch that nobody else uses.

A subject has at most 72 characters and one of these types: `build`, `chore`, `ci`, `docs`, `feat`, `fix`,
`perf`, `refactor`, or `test`. Check both rules before you push:

```sh
python3 scripts/internal/check_dco.py --base origin/main --head HEAD
python3 scripts/internal/check_commit_messages.py --base origin/main --head HEAD
```

| Change | First check | Before the pull request |
| --- | --- | --- |
| Documentation | `./scripts/check.sh docs` | The same |
| One Rust package | `./scripts/check.sh fast <package>`, then a focused test | `./scripts/check.sh affected <package>` |
| Several Rust packages | `./scripts/check.sh plan` | `./scripts/check.sh affected <package>...` |
| TypeScript | `bun install` and `bun run test` in `sdk/typescript` | `bun run check` in `sdk/typescript` |

`fast` only compiles, so it runs zero tests. TypeScript development needs Bun; it also needs Node.js when
the change affects the installed package, because CI tests both. On Windows, run the scripts in Git Bash and
keep the line endings from `.gitattributes`.

CI runs the full suite and the security and contract checks on the pull request. If you cannot run a check,
name it in the pull request.

## Use five commands

Run these from the repository root:

```sh
./scripts/check.sh env
./scripts/check.sh fast <package>
./scripts/check.sh affected [--docs] <package>...
./scripts/check.sh plan
./scripts/check.sh docs
```

`env` reports missing local tools. `fast` gives first feedback for one package library; it does not
compile tests. Run that package's focused tests after `fast`. `affected` checks selected packages
and reverse dependents. `plan` explains owners and validation tiers without executing checks. `docs`
checks permanent Markdown, links, and Rust documentation snippets after documentation changes.

Finish implementation work with `./scripts/check.sh`. Add `api`, `contracts`, `dependencies`,
`generated`, `msrv`, or a special suite when the changed contracts or owning RFC require it.
