# RFC IMP-05 · Connect both quickstarts to local candidate artifacts

**Proposed · P1 · S · SDK and developer experience**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [DX-A01](../analysis/sdk-and-developer-experience.md)

## Problem and evidence

The [Rust](../getting-started/rust.md) and [TypeScript](../getting-started/typescript.md) entry points send pre-publication readers to contributor setup. The standalone manifests still require registry packages. Both clean offline probes stopped at dependency resolution. [SDK-13](RFC-SDK-13-consumer-profiles.md) already demonstrated packed consumers.

## Starting point

**First task** — Run the existing [external verifier](../../scripts/internal/verify_quickstarts.py) for one language at a time and identify the shortest supported path from checkout to the shared order result.

**Dependencies** — Use OSS-03 for publication status and REL-08 for installed consumer evidence.

## Proposal

1. Deliver the missing reader instructions under [OSS-03](RFC-OSS-03-quickstarts.md). Separate builder prerequisites and artifact staging from consumer installation. Reuse its local dependency mechanism and target-matched TypeScript runtime.
2. Link the exact commands and expected output from both guides and standalone READMEs. Keep CLI help and playground development optional.
3. Explain how to distinguish a missing native payload, authentication error and unavailable server. Keep registry commands visibly pending until availability receipts exist.

## Acceptance and evidence

On a clean builder stage artifacts, then run the two isolated consumers with only those artifacts and documented dependencies available. Check orderId 42, processed status and clean session closure. Exercise Node and Bun independently. Remove the optional native package and check the remedy. Record OS, toolchain, setup, build and first-run time separately. Do not count a cache miss as a workflow failure.

## Compatibility and rollback

Keep registry manifests and default features unchanged. Remove the candidate branch of the instructions only after real registry consumption is verified. Fall back to the external verifier if a simplified command breaks.
