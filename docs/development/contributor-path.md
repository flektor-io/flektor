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
