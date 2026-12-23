# Concurrent development

Use a separate branch and worktree for each independent change. Before editing, inspect the
worktree's status and coordinate generated files and shared sources with their current owner.
Keep existing work in its original checkout. A worktree separates source and index state; it does
not isolate build caches, temporary files, storage capacity, or machine load.

Run `python3 scripts/internal/evidence_id.py --preflight` in each checkout. The read-only report
shows the root, branch, source identity, Cargo target resolved by offline metadata, snippet target,
timing output, worktrees, and free bytes. An unavailable target or disk value is unknown, not an
isolation or capacity check. Inspect Cargo configuration, running processes, and output locations
before using the report to plan concurrent work.

Never point two worktrees at the same `CARGO_TARGET_DIR`. Cargo can reuse the artifacts of one
checkout for the other, so a test run may execute code from the wrong source tree.

Reserve enough free space before building. Give independent runs separate `CARGO_TARGET_DIR`,
temporary directories, and `FLEKTOR_TIMINGS_FILE` values when their tools honor them. The Rust
documentation verifier currently overrides `CARGO_TARGET_DIR` with the checkout's `target`;
package staging and some SDK tools also use fixed paths. The same checkout can therefore collide
even when the environment uses different target directories. `./scripts/check.sh` empties its
timings file when it starts: an empty file belongs to a cancelled run and is not a pass. Assign one owner to generated SDK
artifacts and avoid concurrent generation in the same checkout.

Serialize measurements that require an idle machine, or record competing work. After integrating
changes, refresh `./scripts/check.sh evidence`; evidence from an earlier tree does not verify the
new tree. Stop concurrent compilation under disk pressure. For cleanup, inspect
`./scripts/check.sh disk` and use the documented preview workflow with the owner's approval;
never infer ownership from an output's absence or delete another session's work.
