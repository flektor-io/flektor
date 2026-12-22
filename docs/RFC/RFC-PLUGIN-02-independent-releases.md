# RFC PLUGIN-02 · Release connector packages independently of the engine

**Proposed · P3 · Registry, provider and release owners**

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
