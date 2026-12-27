# RFC REL-04 · Distribute public binaries from flektor-io/flektor

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The project is now public. The [CLI](../../apps/cli/src/commands/components.rs) and [previous-index reader](../../scripts/internal/fetch_plugin_registry.py) try GitHub latest before Pages. A permanently signed release snapshot may expire while a refreshed Pages generation is valid. Source availability alone cannot establish package availability.

## Starting point

- **First task** — Audit anonymous URLs and public file contents.
- **Required inputs** — [OSS-17](RFC-OSS-17-scope.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Keep the public repository as the single product origin. Use immutable versioned assets under `https://github.com/flektor-io/flektor/releases/download/<tag>/`. Retain the SDK and six selected runtime packages on public npm. No extra repository, paid bucket or domain is required.
2. Reserve `https://flektor-io.github.io/flektor/plugin-registry/first-party/index.json` and its detached signature for current metadata. Use signed generations under the same Pages tree for renewal. Keep immutable release snapshots for audit. Never assume GitHub latest points at the newest trust generation.
3. Update both readers together. Prefer the verified current Pages pair for fresh resolution. For online recovery allow only explicitly approved, unexpired pairs at or above the accepted floor. A signer must reconcile published and protected local state before advancing. Reject conflicting generations, partial pairs and unexpected redirects. Keep historical locks and explicit offline reuse separate.
4. Audit the [publisher](../../scripts/internal/publish_plugin_packages.py), SDK metadata, CLI manifest, checklists and public verification guide. Verify notices, SBOMs, debug paths and source maps before staging. The maintainer must supply redacted public evidence independent of private logs.
5. Count all assets and enforce [GitHub release limits](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases) before staging. The baseline includes 87 archives and 87 SBOMs. With six targets and 84 fully supported providers these alone would require 1,008 files. Partition future releases by immutable provider versions before reaching the cap.

## Acceptance and evidence

Use fixtures for a fresh Pages generation with a stale latest release, mixed signatures, denied redirects, zero published generations and a disconnected site. Verify anonymous read-back of every required URL during an authorized launch. Do not require public consumers to obtain a GitHub token.

## Failure and recovery

Keep previous signed URLs reachable. Stop publication if free public distribution or redistribution rights are unavailable. Offer local transfer for evaluation and mark public availability pending. A paid CDN or storage account requires a future explicit decision.

## Implementation record

Recorded on 2026-12-23.

### Decisions

- `flektorctl components prepare` reads the Pages pair first and then the pair of the latest release.
  It goes to the next copy only when a pair is unavailable, expired, or older than the accepted
  sequence. A bad signature, another registry identity, or different bytes for an accepted sequence
  stops the command.
- `fetch_plugin_registry.py`, which prepares the next generation, reads both copies. It uses the higher
  sequence and stops when one source cannot be read or the two disagree.
- A pair is one unit: an index without its signature, or the reverse, is an error. Redirects are limited
  to the approved origins.
- The locked and offline paths did not change.

### Evidence

| Scenario | Result |
| --- | --- |
| Fresh Pages index and an older latest release | The Pages index is used |
| Pages unavailable or expired | The release index is used if it is current |
| Signature failure or sequence conflict | The command stops |
| No published generation: both pairs answer 404 | Reported as a first generation by the fetcher |
| Partial pair, denied redirect, one unreachable source | The fetcher stops |

- `components` tests in the CLI library: 15 passed on Windows. Clippy passed for the CLI.
- `test_fetch_plugin_registry`: 9 passed on Windows.

### Public state on 2026-12-23

Anonymous requests to the npm package, the Rust crate, the latest release index, and the Pages index all
answered 404. Nothing is published, so public read-back could not be verified.

### Pending

- **Asset limit.** GitHub accepts at most 1,000 assets in one release. The current catalog needs 174 for
  archives and bills of materials. Full coverage of 84 providers on six targets needs 1,008. The
  [independent provider update](RFC-PLUGIN-02-independent-releases.md#implementation-record) allows
  releases to be split. The repository owner chose one release for each provider (2026-12-24). The
  current catalog fits in one release, so the split is made when the catalog approaches the limit.
- **Publication.** Uploads, signatures, and the anonymous read-back need an authorized launch.
