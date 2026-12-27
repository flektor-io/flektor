# RFC PLUGIN-02 · Release connector packages independently of the engine

**Partially implemented · P3 · Registry, provider and release owners**

## Context and problem

Flektor distributes connector providers as signed packages separate from npm and Cargo.
The [publication catalog](../../plugins/manager/publication-catalog.json) binds package
targets and compatibility. [The publisher](../../scripts/internal/publish_plugin_packages.py)
and [release workflow](../../.github/workflows/release.yml) validate a first-party
inventory. The initial release procedure describes 87 variants. Independent release
must preserve inherited entries, trust and pinned workflow behavior.

## Starting point and prerequisites

**First task** — Dry-run a single-provider update against a local registry.

- Use the reproducible validation and promotion procedure from [RELEASE-02](RFC-RELEASE-02-release-orchestration.md).
- Use the supported extension levels and trust requirements from [PLUGIN-03](RFC-PLUGIN-03-extension-levels.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Trace a provider-only fix from its contract and executable metadata through archive,
   notices, software bill of materials, signature, index and verified installation.
   Identify checks tied to a complete release and retain their coverage.
2. Design a provider version distinct from the engine release. Verify declared engine,
   contract, ABI and protocol compatibility on every claimed target. Require evidence
   for provider failures and cancellation. Keep unsupported targets explicit.
3. Prototype a complete next index from the last verified index plus the changed
   package. Validate the full expected inventory. Preserve unchanged artifact digests.
   Serialize concurrent publications against the prior sequence, reject stale inputs
   and promote only after all referenced archives exist.
4. Follow [registry operations](../security/plugin-registry-operations.md) for trust
   roots, expiry, revocation, source-bound consent and recovery. Keep private and
   community sources distinct. Never silently update a durable execution's pinned version.

## Acceptance criteria

Use test keys and local artifacts. Verify an unrelated package stays byte-identical,
existing pins reopen, new installs select compatible versions and registry substitution,
expired indexes, tampering, missing targets and concurrent writers fail safely. Simulate
interruption between upload and index promotion and prove retry is idempotent.

## Scope and rollback

Keep full-catalog publication available. Recover by issuing a valid newer index under
the approved trust procedure. Never overwrite immutable versions or replay an older
index sequence. Live signing, registry changes and marketplace operations are excluded.

## Verification and handoff

Use isolated dry runs and repository script tests. Run contract and generated checks
when inventories change. Validate packaged consumers on claimed targets. No external
publication, live signing, tag creation or registry mutation is part of this proposal.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

Recorded on 2026-12-23. Everything ran with test packages in a temporary directory. No key was used and
nothing was published.

### Decisions

- `publish_plugin_packages.py --update-package <id>` builds only the named providers. It copies every
  record of the previous index without a change and adds the new versions. Without the option the
  command still publishes the complete catalog.
- The older version of an updated provider stays in the index, so a new project can still select it.
- A published version cannot be published again, and a changed provider that was not named is an error.
- `provenance.json` records the digest of the index that the new one follows. The new
  `check_plugin_promotion.py` compares it with the public index. This detects a second writer even when
  both used the same sequence.
- The index format did not change, so existing clients read the result.

### Checks tied to a complete release

| Check | In an independent update |
| --- | --- |
| Catalog matches the connector inventory and provider versions | Kept, for the complete catalog |
| Every declared target has an archive | Kept, for the named providers |
| Archive contents, license files, permissions, and provenance | Kept, for the named providers |
| All referenced archives are public and unchanged | Kept, for the complete index, by the promotion check |
| Index signature and certified key | Unchanged. The release owner signs the index |

### Acceptance scenarios

| Scenario | Evidence |
| --- | --- |
| Unrelated packages stay byte-identical | `test_one_provider_update_keeps_every_published_record` |
| Concurrent writers | `test_the_second_of_two_concurrent_writers_is_refused` |
| Interruption between upload and promotion, then a retry | `test_an_interrupted_update_resumes_and_repeats_without_a_change` |
| Tampered public archive | `test_a_changed_public_archive_stops_the_promotion` |
| Republished version and unnamed change | `test_a_published_version_and_an_unselected_change_are_refused` |
| Missing target | `test_missing_archive_fails_the_complete_index_build` |
| New installs select the latest compatible version | `installation_plan_resolves_the_latest_compatible_target_and_consent` |
| Another registry, expired index, older sequence, bad signature | Existing tests in `hosting/src/plugin_manager/manager/tests.rs` |

`test_plugin_independent_release` passed 5 tests and `test_publish_plugin_packages` passed 27 on
Windows. Both run in `./scripts/check.sh scripts`.

### Locked projects that start online

A component lock names one exact index. The Host reopens it from the local cache, but only offline mode
accepts an index that has expired or is older than the newest accepted one. In the default online mode
two cases fail, as the code of `PluginTrustStore::verify_index` shows:

- The locked index is more than 30 days old: `Expired`.
- Another project with the same cache accepted a newer index: `Rollback`.

Independent updates raise the sequence more often, so the second case becomes more likely. The workaround
is `offline: true` after `flektorctl components prepare`.

The repository owner decided on 2026-12-24 to keep both refusals, because accepting an older index online
would weaken the revocation policy. The two errors now name the remedies: `flektorctl components prepare
--update`, or offline mode.

### Not covered

- A real provider build, its bill of materials, and a signature with a test key in one run.
- The release workflow still publishes the complete catalog.
- Provider versions follow the workspace version today. The first independent update needs an explicit
  version in that provider's Cargo manifest.
