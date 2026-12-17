# TEST-00: Scheduled parser fuzzing and focused mutation pilot

**Outcome:** Implemented.

**Context:** The scheduled and manually dispatched fuzz matrix omits the existing pgoutput_decoder target, although it is declared in fuzz/Cargo.toml and has seeds in fuzz/seed_corpus.py. The analysis also recommends one focused mutation-testing sample in a deterministic transition or redaction decision module, rather than running cargo-mutants broadly across the workspace.

**Decision:** Complete (P2, 2026-12-11). WP1 was implemented in a21a34e; WP2 was implemented on 2026-11-24. The current macOS validation reran pgoutput_decoder for 47,315 inputs in 31 seconds without a crash, and the clean incident-only mutation pilot tested 54 mutants: 49 caught, 5 unviable, and 0 surviving. A post-ARCH-01 follow-up restored the isolated fuzz manifest, cfg-gated the shared SDK fuzz API for --no-cfg-fuzzing targets, and updated the mutation runner to the current Contracts source path. Focused workflow and mutation-report tests pass. The complete scripts suite ran 658 tests (11 failures, 11 errors, and 1 skipped) in existing repository checks; generated-seed drift, the full repository check, and exact-SHA CI…

**Evidence:** **Parser input is not representative.** Review the decoder entry point and seed parser before enabling the matrix entry. **Fuzz runtime starves other targets.** Reuse existing per-target time budgets; the matrix is parallel and has a 60-minute job timeout. **Mutation survivors add noisy work.** Keep the pilot to one module and require each survivor to correspond to an actionable assertion gap. **Generated corpus grows without review.** Preserve the existing 14-day cache retention and minimize, review, and commit only regression inputs that add coverage.

**Consequences:** No product or contract behavior changes. The scheduled fuzz workload adds one target at current per-target bounds. The mutation pilot adds at most one bounded source module to its existing scheduled/manual job. Monitor total job duration and cache/artifact size; if the workflow exceeds its existing timeout, revert the target addition or reduce the dedicated budget after owner review.

**Source:** [`docs/RFC/RFC-TEST-00-fuzz-and-mutation-coverage.md`](../../RFC/RFC-TEST-00-fuzz-and-mutation-coverage.md). **Related commit:** ["a21a34ef48c5"](https://github.com/flektor-io/flektor/commit/a21a34ef48c5494ff3f6ce01cd86ebcfac3191e8).
