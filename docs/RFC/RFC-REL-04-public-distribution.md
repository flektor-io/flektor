# RFC REL-04 · Publish binaries while keeping source private

**Proposed · P0 · [Release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [first release guide](../releasing/0.1.0-manual-runbook.md) expects a public source repository. Both the [CLI](../../apps/cli/src/commands/components.rs) and [previous-index fetcher](../../scripts/internal/fetch_plugin_registry.py) name the source repository and Pages. Anonymous consumers need an independent distribution channel.

## Starting point

- **First task** — Audit anonymous URLs and public file contents.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Propose a public, artifacts-only repository such as `flektor-io/flektor-releases` on the existing free account. Require owner authorization before creation. Keep private Git history, branches, Actions artifacts and credentials out. Review redistribution rights, notices, source maps, debug paths, SBOM contents and generated source archives before upload.
2. Publish immutable product assets under versioned tags. Bind public manifest commit, private build SHA, inventory digest and version as separate identities. Use a public README with install, verification, platform and support instructions because consumers cannot open private guides.
3. Give registry generations a separate public release namespace, preferably a second free metadata repository. Reserve its latest stable release exclusively for the signed index pair. Keep product tags independent. Document the exact repositories in one reviewed configuration shared by clients and publishing scripts.
4. Set the [publisher](../../scripts/internal/publish_plugin_packages.py) asset base to versioned HTTPS URLs. Audit redirect checks, generated fixtures, SDK metadata, scripted upload destinations and both previous-index URLs. Do not rely on Pages, Actions, private tokens, a purchased domain or a metered bucket.
5. Count all assets and enforce [GitHub release limits](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases) before staging. The baseline includes 87 archives and 87 SBOMs. At six targets, 84 fully supported providers would already require 1,008 files for those two categories. Split future releases by immutable provider version before reaching the cap.

## Acceptance and evidence

Use local HTTP test doubles behind test TLS for private-source denial, anonymous downloads, missing signatures and unexpected redirects. In an authorized launch verify all public URLs without cookies. Test VPN denial with a prepared offline kit. Expose neither private source nor private repository credentials.

## Failure and recovery

Keep previous signed URLs reachable. Stop publication if free public distribution or redistribution rights are unavailable. Offer local transfer for evaluation and mark public availability pending. A paid CDN or storage account requires a future explicit decision.
