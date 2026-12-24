# RFC REL-08 · Prove a clean personal and enterprise install

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [TypeScript guide](../../sdk/typescript/README.md) describes target-specific optional dependencies and online preparation. [Host bootstrap](../../hosting/src/plugin_manager/bootstrap.rs) reads a lock and cached artifacts, while the [CLI](../../apps/cli/src/commands/components.rs) contains explicit network preparation. Verify the actual cold path before advertising automatic downloads.

## Starting point

- **First task** — Test packaged consumers with empty caches.
- **Required inputs** — [REL-07](RFC-REL-07-promotion.md), [REL-09](RFC-REL-09-offline.md), [OSS-04](RFC-OSS-04-bun-node.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Build a clean consumer fixture outside the checkout. Remove developer credentials, local links and ambient caches. Use the promotion interface against local fixtures first. Repeat against public endpoints only during an authorized release. This suite is a gate inside promotion.
2. Run isolated Bun-only and Node.js-only jobs using the same SDK tarball. Check the actual interpreter and package-manager-specific lock. Install the SDK, selected optional runtime and transitive dependencies on macOS ARM64, Windows x64 and both Linux architectures with GNU and musl. Confirm unrelated native packages are absent. Exercise a simple stateless workflow with no plugin and no distribution requests at startup.
3. Start with an explicit project requiring HTTP and no lock. Trace requests and errors. If preparation is required, document the exact CLI step and approval prompt. Test prepared startup, missing runtime, absent consent and a corrupted package. Require useful diagnostics without leaking paths or tokens.
4. On an isolated network use a transported bundle, an offline dependency store and a local test endpoint. Confirm zero attempted distribution requests. Exercise durable restart and recovery with supported local test infrastructure, verifying persisted results and no duplicate committed transition.
5. Verify public CLI and Host extraction, checksums and platform policies on clean machines. Exercise remote connection separately on unsupported local targets where claimed. Do not advertise a public Cargo install until registry publication is independently proven.

## Acceptance and evidence

The six-target TypeScript scope requires at least twelve distinct target and runtime combinations before additional version or network variants. A Node.js pass cannot cover Bun. Record target, exact package hashes, mode, network policy, request counts, test counts, startup duration and outcome. Require one successful clean personal and one restricted-network path per claimed target. Fail missing or skipped coverage. Test an anonymous user without private repository access.

## Failure and recovery

Hold stable promotion for failed required cells. Preserve evidence and reproduce using identical staged bytes. Fix instructions if preparation was undocumented. If binaries change, issue a new candidate and repeat affected checks.

## Implementation record (December 2026)

[OSS-04](RFC-OSS-04-bun-node.md) added isolated consumers that see one interpreter only. This review looked for the
same coverage in the release procedure.

### Defect found

The release smokes, the manual runbook, and the TypeScript service image installed the SDK with
`--omit=optional`. The purpose was to skip Flektor runtimes that are not published yet. The option also
removes the native library of Koffi, which the SDK needs to load the Host. An experiment with npm 11.13 and a
local registry confirmed both effects:

| Installation | Transitive native package | Unpublished optional packages |
| --- | --- | --- |
| With `--omit=optional` | Missing | Skipped |
| Without the option | Installed | Skipped, exit status 0 |

All six commands now omit the option, and a test keeps it out. The service image removes the Flektor runtime
package itself after the installation.

### Coverage

| Target | Bun | Node.js |
| --- | --- | --- |
| Linux x64 GNU | Passed | Passed |
| macOS arm64 | Passed | Passed |
| Linux x64 musl, Linux arm64 GNU and musl, Windows x64 | Pending | Pending |

A missing runtime package gives an error with the remedy on both runtimes. The Host tests cover absent
consent and a corrupted package. The release workflow does not run a Bun consumer yet, and the changed smokes
have not run.
