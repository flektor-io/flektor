# Flektor release roadmap with zero additional spending

**15 proposals · Baseline `84954b4` · Initial target 0.1.0**

Start with [REL-01](RFC-REL-01-local-orchestrator.md) for the release operator or [REL-04](RFC-REL-04-public-distribution.md) for distribution.
The two tasks can proceed independently. The [product roadmap](RFC-product-roadmap.md)
owns the broader release policy. These documents break [RELEASE-02](RFC-RELEASE-02-release-orchestration.md)
into implementation tasks. Reconcile actual availability under [RELEASE-01](RFC-RELEASE-01-version-availability.md)
before making public claims. None of these proposals authorizes creating accounts,
changing repository visibility, signing production artifacts, publishing packages or
spending money. Proposed commands are design examples.

## Budget and audience

The first release must run with zero additional charges and zero available Actions minutes.
Use the existing computers, internet connection and storage. Record disk, power and time
separately. Avoid purchases, trials, billing activation, paid domains, signing subscriptions,
cloud VMs, paid registries and metered services even when they advertise an allowance.
Recheck current account terms before any external operation. If free eligibility is unclear,
stop that operation and retain a local rehearsal. Never silently switch to a paid route.

| Audience | First installation | Ongoing operation |
|---|---|---|
| Individual | Public npm SDK and matching runtime, optional CLI and selected signed components | Existing local cache or deliberate update |
| Company with restricted internet | Approved connected preparation and transfer, even if only GitHub is blocked | Locked offline startup and controlled refresh |
| Isolated company | Verified media with application dependencies, runtime, project bundle and instructions | Local consent, revocation review and audited re-import |
| Maintainer | Existing Mac and Windows PC with free eligible Linux tools | Local builds, isolated signing and independent registry renewal |

Keep source private. Use [public npm packages](https://docs.npmjs.com/creating-an-organization/)
and [public GitHub release assets](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases)
subject to owner approval and redistribution rights. No private package hosting is required.
Paid storage, a CDN, a custom domain or commercial platform certificates require a later
explicit budget decision. Never weaken signature enforcement or enterprise policies to meet cost.

## Implementation order

P0 gates the initial public launch. P1 improves efficiency or optional distribution after
launch. P2 is an optional investigation. Waves express dependency depth only. A lower
priority item never blocks a P0 task. Dependencies supply tested interfaces and fixtures,
not a prior live publication.

| Wave | Priority | Proposal | Direct inputs | First task |
|---|---|---|---|---|
| 0 | P0 | [REL-01 · One local release command for the maintainer](RFC-REL-01-local-orchestrator.md) | None | Map each manual gate to an existing script |
| 0 | P0 | [REL-04 · Publish binaries while keeping source private](RFC-REL-04-public-distribution.md) | None | Audit anonymous URLs and public file contents |
| 1 | P0 | [REL-02 · Freeze inputs and resume interrupted work](RFC-REL-02-release-state.md) | [REL-01](RFC-REL-01-local-orchestrator.md) | Define the plan, journal and invalidation rules |
| 1 | P0 | [REL-09 · Prepare project bundles for disconnected networks](RFC-REL-09-offline.md) | [REL-04](RFC-REL-04-public-distribution.md) | Move one project across a network boundary |
| 1 | P1 | [REL-12 · Keep release validation independent of Actions quotas](RFC-REL-12-ci.md) | [REL-01](RFC-REL-01-local-orchestrator.md) | Trace duplicated checks and denied runner minutes |
| 2 | P0 | [REL-03 · Build six targets on two computers](RFC-REL-03-builders.md) | [REL-02](RFC-REL-02-release-state.md) | Rehearse a Windows handoff with fixture bytes |
| 2 | P0 | [REL-05 · Isolate release signing from builds](RFC-REL-05-signing.md) | [REL-02](RFC-REL-02-release-state.md) | Verify trust roots and rehearse with disposable keys |
| 2 | P1 | [REL-13 · Offer an optional full kit for each target](RFC-REL-13-full-kit.md) | [REL-09](RFC-REL-09-offline.md) | Assemble one platform from verified assets |
| 2 | P1 | [REL-14 · Prepare offline application images for Kubernetes](RFC-REL-14-oci.md) | [REL-09](RFC-REL-09-offline.md) | Run a prepared image with external downloads denied |
| 3 | P0 | [REL-06 · Renew the registry without rebuilding plugins](RFC-REL-06-registry-renewal.md) | [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md) | Advance a test generation across expiry |
| 4 | P0 | [REL-07 · Publish verified artifacts and recover partial releases](RFC-REL-07-promotion.md) | [REL-03](RFC-REL-03-builders.md), [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md), [REL-06](RFC-REL-06-registry-renewal.md) | Interrupt promotion in a local registry double |
| 4 | P1 | [REL-10 · Use approved mirrors without changing trust](RFC-REL-10-mirrors.md) | [REL-04](RFC-REL-04-public-distribution.md), [REL-06](RFC-REL-06-registry-renewal.md), [REL-09](RFC-REL-09-offline.md) | Simulate blocked GitHub and a stale replica |
| 4 | P1 | [REL-11 · Release only affected connector variants](RFC-REL-11-incremental.md) | [REL-02](RFC-REL-02-release-state.md), [REL-06](RFC-REL-06-registry-renewal.md) | Compare a single provider update with a clean build |
| 5 | P0 | [REL-08 · Prove a clean personal and enterprise install](RFC-REL-08-consumer-tests.md) | [REL-07](RFC-REL-07-promotion.md), [REL-09](RFC-REL-09-offline.md) | Test packaged consumers with empty caches |
| 6 | P2 | [REL-15 · Evaluate tokenless npm promotion after launch](RFC-REL-15-npm-identity.md) | [REL-07](RFC-REL-07-promotion.md), [REL-08](RFC-REL-08-consumer-tests.md), [REL-12](RFC-REL-12-ci.md) | Compare publisher identity with builder evidence |

## Launch rehearsal

1. Freeze a clean commit and verify all six targets. Reconcile one SDK, six runtime
   packages, six CLI distributions, six Host distributions, 87 connector variants and
   87 SBOMs. The 193 items span multiple channels and exclude signatures and metadata.
   Derive the authoritative list from the current release plan. Defer crates.io.
2. Demonstrate interrupted transfer, expired evidence, lost connectivity and recovery
   with local fixtures and test keys. Advance the registry by a generation with no new
   build. Schedule the next renewal and identify the backup operator or recovery path.
3. Rehearse promotion against local doubles. Run REL-08 before enabling live writes.
   Verify both a clean personal installation and a disconnected business installation.
   Record digest, target, pass counts, duration, download sizes and unresolved limitations.
4. Require explicit release approval separately. During authorized promotion repeat
   public checks anonymously before stable announcement. Mark every missing platform,
   external verification or unresolved policy as pending. An unavailable public channel
   permits a local demonstration only.

For each implementation change, inspect current source and the relevant feature guide,
run the owning tests, documentation checks and required repository suites, and record
results against the exact revision. Keep the [manual guide](../releasing/0.1.0-manual-runbook.md)
as the operational reference until the replacement passes the same gates.
