# RFC OSS-20 · Decide whether to announce the first release

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[RELEASE.md](../../RELEASE.md) and the [first-release guide](../releasing/README.md) describe different operating routes. A public repository, successful build or published tarball alone cannot show that an individual or enterprise can use the complete product. The release owner needs one evidence-based decision.

## Starting point

- **First task** — Build a pass, fail and pending evidence table.
- **Required inputs** — [OSS-02](RFC-OSS-02-discovery.md), [OSS-07](RFC-OSS-07-history.md), [OSS-12](RFC-OSS-12-exposure.md), [OSS-16](RFC-OSS-16-baselines.md), [REL-08](RFC-REL-08-consumer-tests.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Freeze the candidate SHA, tree digest, scope and artifact inventory. Maintain one row per requirement with owner, command or check, target, expected outcome, observed count, evidence reference, timestamp and status. Distinguish passed, failed, pending and explicitly out-of-scope. Redact personal paths and credentials.
2. Before external writes require branch and history checks, authentic baselines, generated changelog, version consistency, license clearance, signing rehearsal, eligible zero-charge infrastructure, recovery drill and a working reporting path. Verify source and packaged examples. A missing P0 result blocks authorization.
3. Run promotion against fixtures before requesting release approval. In an authorized publication verify anonymous versioned assets, index and signature, npm candidate and any included crates before moving stable pointers. Record the first public write separately from announcement.
4. Require Bun first and Node.js separately for every claimed TypeScript target. Record real engine startup, workflow output, selected plugin, offline transfer, durable restart and consumer-visible errors. Verify a clean installation by stable name after promotion. Mark any unproven capability pending.
5. Announce only after independent read-back. Publish supported platforms, limits, deployment assumptions, offline refresh instructions and known issues. Assign the next registry renewal and a backup procedure. Preserve evidence of time, bytes and charges without adding a paid service.

## Acceptance and evidence

Exercise a complete local rehearsal, a skipped target, an expired index, a missing Bun result, an unavailable optional Cargo channel and an interruption after one immutable public write. Confirm no skipped or stale evidence is presented as success. Distinguish a ready-to-publish decision from a verified public launch.

## Failure and recovery

Withhold announcement on any required failure. Preserve receipts, identify affected users and authorize a corrected release or higher index generation where needed. Never advertise a rollback of already public bytes or claim compatibility without evidence.
