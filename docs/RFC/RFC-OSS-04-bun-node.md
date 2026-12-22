# RFC OSS-04 · Make Bun the primary TypeScript path and support Node.js independently

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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
