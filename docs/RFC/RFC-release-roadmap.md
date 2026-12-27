# Flektor open source and release roadmap

**36 proposals · 20 OSS and 16 REL · Public repository · Initial target 0.1.0**

This is the shared index for the public launch. The [product roadmap](RFC-product-roadmap.md)
owns longer-term design. [RELEASE-01](RFC-RELEASE-01-version-availability.md) defines
availability and [RELEASE-02](RFC-RELEASE-02-release-orchestration.md) describes the common
release process. The tasks below make those decisions actionable for a public repository.
They supersede the earlier private-source assumptions in this series. They do not
authorize account changes, history rewriting, release tags, production signing or publishing.

## Start here

For one session begin with [OSS-17](RFC-OSS-17-scope.md) to settle the candidate inventory.
For parallel work, start independent reviews of the front page ([OSS-01](RFC-OSS-01-landing.md)),
integration history ([OSS-06](RFC-OSS-06-branches.md)), reporting ([OSS-11](RFC-OSS-11-reporting.md)), compatibility references
([OSS-16](RFC-OSS-16-baselines.md)) and Windows manifest handling ([OSS-18](RFC-OSS-18-versions.md)).
Claim paths before editing. Use separate worktrees for concurrent changes.
One integration owner should coordinate all edits to release.yml and one should
coordinate the README and quickstarts. Use fixtures before any authorized deployment.

The initial public review compared main `9986c0e` with dev `a948968`.
Counts and availability describe that snapshot. Recheck the actual candidate and
account settings before making decisions. Local work continued during review.
Keep evidence tied to immutable inputs and distinguish checked-in behavior from proposals.

## First implementation handoff

| RFC | Repository result | Evidence still needed outside this checkout |
|---|---|---|
| OSS-01 | [Product entry page](../../README.md) and internal workflow notes separated | [Pre-release label, language routes and expected JSON](RFC-OSS-01-landing.md#implementation-record) in the README |
| OSS-06 | [Pinned review procedure](../development/integration.md) and stale range detection | Actual owner reviews, DCO reconciliation and merge decision |
| OSS-11 | [Private reporting policy](../../SECURITY.md) with email fallback | Confirm notification delivery and backup coverage privately |
| OSS-16 | [Consolidated checkpoint](../../api/compatibility-baseline.json) selected for both surfaces | Candidate API and protocol evidence on CI |
| OSS-17 | [Checked product inventory](../releasing/README.md) and archive verification | Signed candidate artifacts and anonymous read-back |
| OSS-18 | [Shared version resolution](../../scripts/internal/release_version_schema.py) for staging and SBOMs | Rehearsal on each supported builder |

## Non-negotiable launch requirements

- **Zero additional spending.** Use existing hardware and free standard runners only.
  Check [Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions),
  cache and artifact storage, provider terms and account eligibility. No purchases, trials,
  billing activation, larger runners, metered buckets, custom domains or paid certificates.
  Stop an uncertain operation and preserve the local route. Record power, disk and time separately.
- **Bun first.** The primary TypeScript path installs and executes under Bun without
  Node.js or npm executables. Node.js with npm remains independently supported and tested
  without Bun. Both consume the same npm tarballs. Record real interpreter, platform,
  lockfile, native payload and verification outcome. Publisher tools are separate.
- **Personal and enterprise use.** Demonstrate a clean public install and a prepared
  offline install. Also exercise npm access with GitHub blocked. Supply dependencies,
  runtime, locked components, verified metadata and instructions for destination consent.
  Keep plugins selective by default. Never trade signature enforcement for convenience.
- **Public infrastructure.** Use the existing repository, standard GitHub Actions,
  immutable GitHub Releases, Pages and public npm. Preserve a local rehearsal when
  Actions is unavailable. Use a single protected Pages writer for registry renewal
  and documentation. Keep signing material away from PRs and build jobs.
- **Conditional channels.** Rust source and registry availability differ. Qualify
  crates.io in parallel. If included, OSS-19 becomes mandatory before approval.
  A mature website, full kit and OCI images are optional. Redistribution clearance
  is always required even when broader license automation remains pending.

## Implementation order

P0 gates the initial release. P1 improves an optional channel or later maintenance.
A wave is the earliest dependency depth. Direct inputs are reviewed decisions,
interfaces or test fixtures. A prior live publication is never a prerequisite.
REL-07 supplies a simulated promotion for REL-08 before OSS-20 authorizes a launch decision.

| Wave | Priority | Proposal | Direct inputs | First task |
|---|---|---|---|---|
| 0 | P0 | [OSS-01 · Show the product README on GitHub](RFC-OSS-01-landing.md) | None | Resolve the implicit README through the public API |
| 0 | P0 | [OSS-06 · Integrate dev into a releasable main](RFC-OSS-06-branches.md) | None | Inventory the branch delta and parallel work |
| 0 | P0 | [OSS-11 · Provide a private security reporting path](RFC-OSS-11-reporting.md) | None | Reconcile the security policy and issue forms |
| 0 | P0 | [OSS-16 · Restore verifiable compatibility references](RFC-OSS-16-baselines.md) | None | Resolve both historical references from a fresh clone |
| 0 | P0 | [OSS-17 · Use one product and target inventory for 0.1.0](RFC-OSS-17-scope.md) | None | Compare release docs, inventories and workflow matrices |
| 0 | P0 | [OSS-18 · Resolve Cargo versions and support Windows line endings](RFC-OSS-18-versions.md) | None | Test the same manifest bytes under LF and CRLF |
| 1 | P0 | [REL-01 · One release procedure for Actions and local builds](RFC-REL-01-local-orchestrator.md) | [OSS-17](RFC-OSS-17-scope.md), [OSS-18](RFC-OSS-18-versions.md) | Map each manual gate to an existing script |
| 1 | P0 | [REL-04 · Distribute public binaries from flektor-io/flektor](RFC-REL-04-public-distribution.md) | [OSS-17](RFC-OSS-17-scope.md) | Audit anonymous URLs and public file contents |
| 1 | P0 | [OSS-02 · Describe Flektor accurately in GitHub search](RFC-OSS-02-discovery.md) | [OSS-01](RFC-OSS-01-landing.md) | Draft the description and check every public link |
| 1 | P0 | [OSS-03 · Make the first workflow runnable before and after release](RFC-OSS-03-quickstarts.md) | [OSS-17](RFC-OSS-17-scope.md) | Reproduce both installations in clean directories |
| 1 | P0 | [OSS-07 · Reconcile historical DCO and commit message checks](RFC-OSS-07-history.md) | [OSS-06](RFC-OSS-06-branches.md) | Run both PR checks against the proposed range |
| 1 | P0 | [OSS-12 · Review what became public with the repository](RFC-OSS-12-exposure.md) | [OSS-11](RFC-OSS-11-reporting.md) | Inventory public surfaces and assign a private reviewer |
| 1 | P0 | [OSS-14 · Separate fork validation from privileged workflows](RFC-OSS-14-actions.md) | [OSS-11](RFC-OSS-11-reporting.md) | Classify events, permissions and trusted inputs |
| 1 | P1 | [OSS-09 · Define community conduct and maintainer responsibilities](RFC-OSS-09-community.md) | [OSS-11](RFC-OSS-11-reporting.md) | Assign private reporting and escalation responsibilities |
| 1 | P1 | [OSS-10 · Separate release status from contract versions](RFC-OSS-10-support.md) | [OSS-17](RFC-OSS-17-scope.md) | List conflicting version and availability claims |
| 1 | P1 | [OSS-15 · Document redistribution for personal and commercial use](RFC-OSS-15-licensing.md) | [OSS-17](RFC-OSS-17-scope.md) | Trace notices from dependencies to shipped archives |
| 1 | P1 | [OSS-19 · Qualify six Rust packages for crates.io](RFC-OSS-19-cargo.md) | [OSS-16](RFC-OSS-16-baselines.md), [OSS-17](RFC-OSS-17-scope.md), [OSS-18](RFC-OSS-18-versions.md) | Build a dependency graph from Cargo metadata |
| 2 | P0 | [REL-02 · Freeze inputs and resume interrupted work](RFC-REL-02-release-state.md) | [REL-01](RFC-REL-01-local-orchestrator.md) | Define the plan, journal and invalidation rules |
| 2 | P0 | [REL-09 · Prepare project bundles for disconnected networks](RFC-REL-09-offline.md) | [REL-04](RFC-REL-04-public-distribution.md) | Move one project across a network boundary |
| 2 | P0 | [OSS-04 · Make Bun the primary TypeScript path and support Node.js independently](RFC-OSS-04-bun-node.md) | [OSS-03](RFC-OSS-03-quickstarts.md) | Run the same order from two independent consumer projects |
| 2 | P0 | [OSS-13 · Protect integration branches, release tags and environments](RFC-OSS-13-protection.md) | [OSS-06](RFC-OSS-06-branches.md), [OSS-12](RFC-OSS-12-exposure.md) | Capture effective settings and recovery options |
| 2 | P0 | [REL-12 · Validate on standard GitHub runners with local fallback](RFC-REL-12-ci.md) | [REL-01](RFC-REL-01-local-orchestrator.md), [OSS-14](RFC-OSS-14-actions.md) | Trace duplicated checks and denied runner minutes |
| 3 | P0 | [REL-05 · Isolate release signing from builds](RFC-REL-05-signing.md) | [REL-02](RFC-REL-02-release-state.md), [OSS-13](RFC-OSS-13-protection.md), [OSS-14](RFC-OSS-14-actions.md) | Verify trust roots and rehearse with disposable keys |
| 3 | P0 | [REL-15 · Verify npm trusted publishing before launch](RFC-REL-15-npm-identity.md) | [REL-02](RFC-REL-02-release-state.md), [OSS-13](RFC-OSS-13-protection.md), [OSS-14](RFC-OSS-14-actions.md) | Compare publisher identity with builder evidence |
| 3 | P1 | [REL-03 · Recover six target builds on two computers](RFC-REL-03-builders.md) | [REL-02](RFC-REL-02-release-state.md) | Rehearse a Windows handoff with fixture bytes |
| 3 | P1 | [REL-16 · Prove the Linux sandbox on a recent kernel](RFC-REL-16-linux-sandbox-evidence.md) | [REL-12](RFC-REL-12-ci.md) | Start a virtual machine with a recent kernel in the sandbox job |
| 3 | P1 | [REL-13 · Offer an optional full kit for each target](RFC-REL-13-full-kit.md) | [REL-09](RFC-REL-09-offline.md) | Assemble one platform from verified assets |
| 3 | P1 | [REL-14 · Prepare offline application images for Kubernetes](RFC-REL-14-oci.md) | [REL-09](RFC-REL-09-offline.md) | Run a prepared image with external downloads denied |
| 3 | P1 | [OSS-05 · Deploy public guides without replacing the registry](RFC-OSS-05-pages.md) | [OSS-04](RFC-OSS-04-bun-node.md), [REL-04](RFC-REL-04-public-distribution.md) | Map both producers of GitHub Pages content |
| 3 | P1 | [OSS-08 · Provide a short first contribution path](RFC-OSS-08-contributing.md) | [OSS-07](RFC-OSS-07-history.md), [REL-12](RFC-REL-12-ci.md) | Rehearse a documentation-only fork PR |
| 4 | P0 | [REL-06 · Renew the registry without rebuilding plugins](RFC-REL-06-registry-renewal.md) | [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md) | Advance a test generation across expiry |
| 5 | P0 | [REL-07 · Publish verified artifacts and recover partial releases](RFC-REL-07-promotion.md) | [REL-05](RFC-REL-05-signing.md), [REL-06](RFC-REL-06-registry-renewal.md), [REL-12](RFC-REL-12-ci.md), [REL-15](RFC-REL-15-npm-identity.md) | Interrupt promotion in a local registry double |
| 5 | P1 | [REL-10 · Use approved mirrors without changing trust](RFC-REL-10-mirrors.md) | [REL-04](RFC-REL-04-public-distribution.md), [REL-06](RFC-REL-06-registry-renewal.md), [REL-09](RFC-REL-09-offline.md) | Simulate blocked GitHub and a stale replica |
| 5 | P1 | [REL-11 · Release only affected connector variants](RFC-REL-11-incremental.md) | [REL-02](RFC-REL-02-release-state.md), [REL-06](RFC-REL-06-registry-renewal.md) | Compare a single provider update with a clean build |
| 6 | P0 | [REL-08 · Prove a clean personal and enterprise install](RFC-REL-08-consumer-tests.md) | [REL-07](RFC-REL-07-promotion.md), [REL-09](RFC-REL-09-offline.md), [OSS-04](RFC-OSS-04-bun-node.md) | Test packaged consumers with empty caches |
| 7 | P0 | [OSS-20 · Decide whether to announce the first release](RFC-OSS-20-launch.md) | [OSS-02](RFC-OSS-02-discovery.md), [OSS-07](RFC-OSS-07-history.md), [OSS-12](RFC-OSS-12-exposure.md), [OSS-16](RFC-OSS-16-baselines.md), [REL-08](RFC-REL-08-consumer-tests.md) | Build a pass, fail and pending evidence table |

## Evidence and handoff

1. For each task record the source commit, owner, changed paths, acceptance results,
   actual tests run and remaining limitations. Run documentation checks and the affected
   repository suites. Keep missing evidence pending. Do not alter generated files manually.
2. Reconcile one SDK, six native npm packages, six CLI archives, six Host archives,
   87 providers and 87 SBOMs against the approved inventory. These 193 items span
   different channels. Signatures, indexes, conditional crates and receipts are additional.
3. Execute at least twelve TypeScript consumer combinations for six claimed targets,
   with Bun first and Node.js independently. Test interrupted promotion, stale metadata,
   missing credentials, offline recovery and independent renewal. Record required
   network access and package sizes. Never infer a successful download from a build.
4. Use [the launch decision](RFC-OSS-20-launch.md) for the pre-publication review.
   After separate owner approval, repeat anonymous checks on published bytes,
   verify stable pointers and identify the next registry renewal before announcing.
   Until the shared tooling proves parity, retain the [manual procedure](../releasing/0.1.0-manual-runbook.md)
   as a reference and document unresolved discrepancies.
