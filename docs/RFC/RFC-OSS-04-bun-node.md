# RFC OSS-04 · Make Bun the primary TypeScript path and support Node.js independently

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [SDK guide](../../sdk/typescript/README.md) lists Bun 1.4+ and Node.js 22.13+. The [quickstart](../../examples/quickstart/typescript/package.json) invokes Bun to build and Node to execute. The [SDK manifest](../../sdk/typescript/packages/sdk/package.json) declares a Node engine. Existing mixed-tool CI cannot by itself demonstrate either standalone installation.

## Starting point

- **First task** — Run the same order from two independent consumer projects.
- **Required inputs** — [OSS-03](RFC-OSS-03-quickstarts.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Present Bun first in the README, quickstart, deployment guide and support matrix. In a clean directory with Bun alone, stage the reviewed package set or, after publication, use `bun add @flektor-io/sdk`. Execute the [TypeScript entry point](../../examples/quickstart/typescript/src/main.ts) directly with `bun run src/main.ts`. Include the YAML at the expected path. No Node executable, npm CLI or intermediate compilation may be required for this route.
2. Maintain an independent Node.js example with npm and a minimal ESM entry point or a documented npm-only TypeScript build. Use `npm install @flektor-io/sdk` after availability. Run it on a machine without Bun. Reuse workflow and assertions, with separate package-manager lockfiles in isolated fixtures.
3. Verify the actual executable identity, SDK exports, optional target package, native bridge loading through Koffi, runtime payload checks and shutdown. Inspect package lifecycle requirements under default Bun policy. Never globally enable dependency scripts or silently fall back to Node. Test any exposed CLI separately from SDK use.
4. Split [SDK CI](../../.github/workflows/sdk-quality.yml) into independent consumer runs over identical validated tarballs. Start with the documented Bun floor and pinned Bun 1.5.0, plus Node 22.13.0 and the current pinned upper test version. Deduplicate identical versions. Record exact versions and refresh against repository policy. Publisher tooling may use npm without imposing npm on Bun consumers.
5. Prepare each dependency cache independently, disconnect distribution access and rerun with a verified project bundle. Verify local creation and remote connection independently. Keep workflow semantics and durability in the same Rust runtime.

## Acceptance and evidence

For each claimed runtime and platform, record installer, actual process, lock digest, package hashes and result. Test the order output, plugin startup, durable recovery, missing optional payload and wrong libc. A Bun build followed by Node execution counts only as a mixed tooling check. Bun success is a first-release requirement and cannot be inferred from Node success.

## Failure and recovery

Keep the last verified fixtures. If a platform fails under either runtime, mark that cell pending, investigate the bridge or package selection and hold its support claim. Do not hide a Bun failure by changing the default example to Node.js.

## Implementation record

Recorded on 2026-12-23. Both runs used the same two packed files, a container without a network, and a
`PATH` that contains the tools of one runtime only.

| Item | Bun | Node.js |
| --- | --- | --- |
| Version | 1.4.5 | 26.14.0 |
| Tools on `PATH` | `bun`, `sh` | `node`, `npm`, `env`, `sh` |
| Installation | `bun add @flektor-io/sdk` | `npm install @flektor-io/sdk` |
| Command | `bun run src/main.ts` | `node src/main.mjs` |
| Process that ran | `bun` | `node` |
| Native package selected | `runtime-linux-x64-gnu` | `runtime-linux-x64-gnu` |
| Output `{"orderId":42,"status":"processed"}` | Yes | Yes |
| First and second run | 517 ms, 206 ms | 558 ms, 264 ms |
| Native package removed | Error with the remedy | Error with the remedy |

The native bridge loads through Koffi in both. Bun needed no permission for a dependency script.

The TypeScript guide now starts with Bun and needs no build step for either runtime. The build with Bun for
Node.js stays as a third, mixed path. The consumer job of `sdk-quality` runs both checks for the minimum and
the current pair of versions. Before, it used the current pair only.

### macOS arm64, 2026-12-23

`smoke_typescript_consumer.py` ran on macOS 27 at `fe868b4c5` with the STORAGE-01 change, published
as `3e4e73428`. The registry was local for the Flektor packages and public for the others.

| Item | Bun | Node.js |
| --- | --- | --- |
| Version | 1.5.0 | 24.23.0 |
| Native package selected | `runtime-darwin-arm64` | `runtime-darwin-arm64` |
| Expected output | Yes | Yes |
| First and second run | 919 ms, 101 ms | 714 ms, 161 ms |
| Native package removed | Error with the remedy | Error with the remedy |

The installed package loads its native library in the `runtime`, `service`, and `testing` profiles
with Node.js. These checks ran with Bun:

- **PostgreSQL recovery.** The durable conformance test passed against PostgreSQL 17 with TLS. The
  order fulfillment example, with only `bun` on `PATH`, stopped with `--crash` after its reservation. A
  second run finished the same order without another reservation.
- **Service profile.** All 11 tests passed, with a Redis server that uses TLS.

A plugin that `flektorctl plugin init` creates also builds, starts in its own process, passes its two
fixtures, and packages on macOS. macOS and Windows accept only signed native packages, and `flektorctl
plugin install` now gives that reason for an unsigned one. With an index signed by a disposable key, the
same package was installed after interactive consent, listed, started, and returned its input. A
wrong key and a session without a terminal were refused.

### Not covered

- Windows, Linux arm64, and Linux with musl.
- Native plugin startup from the SDK, which needs packages signed with a first-party key.
- A remote connection under Bun alone. The remote client
  was checked with Node.js in [SDK-13](RFC-SDK-13-consumer-profiles.md).
- The changed CI step has not run. Its result is pending.
