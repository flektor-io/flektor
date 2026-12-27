# RFC REL-13 · Offer an optional full kit for each target

**Blocked · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [footprint measurements](SDK-12-connector-footprint-measurements.md) and [asset inventory](SDK-12-plugin-publication-assets.csv) allow a direct comparison. The historical Linux x64 GNU SDK and runtime total 20,843,800 compressed bytes. Fifteen measured archives add 37,193,161 bytes. Shipping them by default would make users of a single connector download every provider.

## Starting point

- **First task** — Assemble one platform from verified assets.
- **Required inputs** — [REL-09](RFC-REL-09-offline.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Keep the standard SDK and matching runtime lean. Offer an optional archive per supported target containing verified CLI, Host, compatible providers, index pair, notices, SBOMs, inventory and verification instructions. List SDK dependency coverage separately for Bun and Node.js. Never assume the archive includes either interpreter. Avoid implying that arbitrary npm applications are included.
2. Assemble from the same immutable artifacts as the standard release. Preserve individual package signatures and hashes. Include target, profiles, source versions, registry sequence and preparation time. Label an unprepared full catalog separately from a project-specific offline bundle.
3. Prefer local assembly on demand when hosting duplicates would exceed limits. No additional paid storage or mandatory npm package per connector. Check free disk, extraction bounds, archive paths and target identity before installation.
4. Let the user select a project subset. Verify the selected artifacts and obtain destination-specific consent before activation. Having an executable in the archive never authorizes its code or permissions. Preserve separate sidecar execution.
5. Document the refresh process for disconnected enterprises. A stale raw catalog cannot be accepted as fresh. Prepare project locks while metadata is valid and transport renewed trust information under the offline policy.

## Acceptance and evidence

Recompute compressed and unpacked sizes on all six release builds. Historical totals are approximately 19.88 MiB base, 21.41 MiB with HTTP and 55.35 MiB with all measured Linux x64 providers, using bytes divided by 1,048,576. Measure actual final archives separately. Test selective extraction, unsupported providers, corrupted entries and no unsolicited launches.

## Failure and recovery

Withdraw the optional kit from recommended downloads if validation fails. Retain standard packages and the project-specific offline path. Do not silently place the full kit in optional runtime dependencies.

## Implementation record (December 2026)

Status: blocked by missing inputs. The kit must reuse the immutable release artifacts, and none exist.

For a selected subset, `flektorctl components prepare --bundle` already exports the lock, the verified packages,
the index, and the trust ledger. It does not transfer consent. Tests of the package installer cover extraction
limits, unsafe paths, target identity, and corrupted entries.

The [footprint report](SDK-12-connector-footprint-measurements.md) has sizes for 44 of the packages from an
earlier commit. They are not sizes of a release. This optional format can wait until the first release: the
[roadmap](RFC-release-roadmap.md) does not require it for the launch.
