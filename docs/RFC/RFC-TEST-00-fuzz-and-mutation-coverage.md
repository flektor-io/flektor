# RFC TEST-00: Scheduled parser fuzzing and focused mutation pilot

**Status:** Complete (P2, 2026-12-11). WP1 was implemented in `a21a34e`; WP2 was implemented on 2026-11-24. The current macOS validation reran `pgoutput_decoder` for 47,315 inputs in 31 seconds without a crash, and the clean incident-only mutation pilot tested 54 mutants: 49 caught, 5 unviable, and 0 surviving. A post-ARCH-01 follow-up restored the isolated fuzz manifest, cfg-gated the shared SDK fuzz API for `--no-cfg-fuzzing` targets, and updated the mutation runner to the current Contracts source path. Focused workflow and mutation-report tests pass. The complete scripts suite ran 658 tests (11 failures, 11 errors, and 1 skipped) in existing repository checks; generated-seed drift, the full repository check, and exact-SHA CI limitations are recorded below.

This closed RFC is summarized in the [decision record](../architecture/decisions/TEST-00-fuzz-and-mutation-coverage.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-test-00-scheduled-parser-fuzzing-and-focused-mutation-pilot"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-add-the-postgresql-output-decoder-target-to-scheduled-fuzzing"></a>
<a id="wp2-one-module-mutation-pilot-extension"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
