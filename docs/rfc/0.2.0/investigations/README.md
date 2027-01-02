# Evidence and investigation log

[Baseline and runnable adapter probes](../../evidence-0.2.0.md) · [Guide](../README.md)

The first audit used individual PR heads. Its integration conflicts and earlier admin test failure
are historical. The integrated tree has the corrected count and sibling visibility configuration.
Cargo manifests still identify 0.1.2. Use the actual published 0.1.3 writer once available.

## Expression comparison

Run from sdk/typescript with the built local SDK and real kernel. This is the algorithm used
to replay the catalog. Preserve the exact case and record the loaded Wasm hash for release runs.

```ts
import { readFileSync } from "node:fs"
import { evaluateExpression } from "@flektor-io/sdk/kernel"
const rust = readFileSync("../../engine/core/src/expressions/catalog.rs", "utf8")
const rows = JSON.parse(readFileSync("packages/authoring/src/generated/expression-operators.json", "utf8"))
const names = new Set(rows.map((r: { name: string }) => r.name))
for (const [, name, raw] of rust.matchAll(/name: "(\$\w+)"[^]*?example: r#"(.*?)"#,/g)) {
  try {
    await evaluateExpression(JSON.parse(raw), {
      now: new Date("2026-01-02T03:04:05Z"),
      functions: { "app.double": { version: "1", args: 1, fn: (x: number) => x * 2 } }
    })
    console.log(name, names.has(name), "ok")
  } catch (error) {
    console.log(name, names.has(name), error instanceof Error && "code" in error ? error.code : "unknown")
  }
}
```

The local build reproduced 192 evaluations and 19 unavailable references out of 211. All recorded
names, lines, membership flags and outcomes matched the earlier run. This measures availability.
The [matrix](../inventories/kernel-expressions.md) assigns comparison of actual values to 17B.
A regex can miss a reformatted entry. Compare the native inventory count before accepting a run.

## Findings and remaining experiments

| PR | Evidence available now | Experiment, decision and required proof |
| --- | --- | --- |
| 12B | Main pinned 145 routes; the implementation adds 21 routes, compiler-backed TypeScript surface evidence, and nine-operation Archive coverage through both SDK session facades. The equal-row-count internal Worker mutation fails as expected. | Keep archive availability conditional on Host archive storage and audit composition; retain the Rust Host integration's Docker/service precondition as separate infrastructure evidence. |
| 14A | One pending loader cancelled both starts. | Barrier before abort. Record calls, registrations, peer state and remaining listeners. |
| 15C | Earlier PostgreSQL recovery succeeded for a lost approval reply at 3951aaed. | Repeat against the candidate in both SDKs with restart and altered payload. Compare persisted revision and receipt. |
| 16B | Stub returned one byte for four, TS supplied three zeroes. | Separate malformed transport from real S3. Capture requested ranges and decoded lengths on both. |
| 18A | opened occurred before the provider was invoked. | Capture RPC and fallback counts over actual loopback. Reject a second invocation after partial progress. |
| 19B | Saved start, one failed enqueue and a successful duplicate with no delivered job. | Require durable preflight rejection or atomic intent plus restart recovery. |
| 20A/B | Empty fixture grants explain denial before Apply. | Use the [permission map](../../0020-replay-migrations.md), prove the proxy saw success and query after replacement. |
| 21A | Acceptance and expiry were separately covered. | Force simultaneous decisions. Report a defect only if the committed transition oracle fails. |
| 22A | Index activation depends on scope and options. | Start two replicas, remove one scope locally, query from the other and verify cursor rotation. |
| 24B/C | Universal lacks Kafka. Provider code moved under hosting. | Install each actual target, rotate credentials and restart brokers. Bind evidence to profile hash. |
| 25C | Earlier standalone targets included zero-test runs. | Enumerate selected cases, create disposable provider resources and verify their removal. |
| 26A | Circuit-open returned rejected, false, true despite missing TS category. | Run the [registry test](../contracts/error-model.md) through both public packages. |
| 28B | No matched performance baseline established. | Use the fixed sample budget in RFC 0028. Mark timeouts incomplete and omit prolonged load. |
| 29A | Debug native quickstart exited on signal 4. Raising two stack settings together did not isolate the cause. | Hold target, archive and app constant. Change one of optimization, Rust stack and Koffi stack per run. Require default release success. |

For each unresolved experiment attach source SHA, target, fixture identity, expected state, actual
state and redacted evidence. Unavailable services leave the corresponding claim pending. Never
resolve a blocker by weakening authorization, skipping a test or switching to a different provider.

## Earlier live control transcript

The historical PostgreSQL approval experiment ran against 3951aaedf5. Preserve the following
sequence for 14B, 15A and 15C. Revisions 3 and 5 are observations for that seed. Assert the
same committed revision across retries instead of hardcoding incidental values for new seeds.

| Step | Observed result | Target assertion |
| --- | --- | --- |
| Repeat start with same key and input, change request ID | Same server-selected execution, different from proposed ID | Handle and subscription use returned identity |
| Change input under the same key | IDEMPOTENCY_CONFLICT | No second execution |
| Decide with empty form and drop first success | TRANSPORT_UNAVAILABLE at caller | Proxy records upstream success and one suppressed response |
| Query by command ID | COMMAND_STATUS_APPLIED at revision 3 | Persisted decision and receipt agree |
| Repeat original intent | COMMAND_STATUS_DUPLICATE at revision 3 | No new transition |
| Change intent to cancel under same ID | EXECUTION_CONFLICT, workflow succeeded at revision 5 | No overwrite of original decision |
| Reopen Host and repeat lookup | APPLIED followed by DUPLICATE on retry | Same receipt after restart |
| Consume result twice | Rust ENGINE_INVALID_RESPONSE, TS EXECUTION_RESULT_CONSUMED on second read | Typed consumed classification in both, preserve legacy codes |

## Consumer and tooling investigation

The earlier Rust consumer used local paths with testing and code. Node and Bun selected the
Darwin ARM64 optional runtime. Missing runtime and empty caches produced reinstall guidance.
Eight entries loaded through import and require. NestJS required its optional peer. Initial
debug quickstarts exited on signal 4. Combined Koffi 8 MiB and Rust 16 MiB stacks allowed two
consecutive runs. Those values are experimental inputs only. Run the single-variable experiment
in 29A. Keep flektor runtime prepare distinct from the flektorctl operator package.

During this planning pass a separate Cargo project compiled the current raw consumer and
RuntimeEventSink adapter against the source paths with runtime. The stored TS declarations
accepted the connector object but rejected the string form as a JsonObject mismatch. Mixing
fresh SDK sources with cached client declarations also failed on missing artifact and binding
members. A clean source copy regenerated contracts, rebuilt kernel and SDK declarations and
passed SDK type checking. Both connector forms and the raw example passed a strict external
NodeNext declaration check. These are compilation results only. No installed release is certified.

Use a disposable checkout and frozen workspace dependencies. Run from sdk/typescript.

```sh
bun run generate
(cd packages/kernel && bunx --no-install --bun tsdown)
(cd packages/sdk && bunx --no-install --bun tsdown)
node_modules/.bin/tsc -p packages/sdk/tsconfig.json
```

For the declaration regression compile the current TS consumer twice, once with the object
and once with connectors set to an array containing the string data-validation. Resolve the
two SDK imports against fresh dist/index.d.ts and dist/runtime.d.ts. Use strict, noEmit,
NodeNext, ES2022, exactOptionalPropertyTypes and Node types. Repeat from the actual archive
without paths mappings for 29A. The declaration build above omits native and Wasm packaging.

## Historical branch negotiation

The follow-up report found textual conflicts in 86 of 120 pairs across 16 then-open heads,
with 11 distinct digest identities including main. These short identifiers locate historical
observations only. The integrated branch supersedes that merge simulation. Do not populate
a compatibility allowlist using prefixes. Resolve full digests from signed release inputs
and verify handshake, durable activation and saved-data compatibility independently in 12A/B.

| Historical head | Commit prefix | npm | Digest prefix | Accepted heads by digest |
| --- | --- | --- | --- | --- |
| 117 | d843d006ea | 0.1.2 | acf8d8bee9 | 117, 119, main |
| 118 | d8013f9879 | 0.1.2 | b2c7a630f7 | 118 |
| 119 | cb8ba7529f | 0.1.2 | acf8d8bee9 | 117, 119, main |
| 120 | ca9b2f87d2 | 0.1.2 | 34cc9989b3 | 120 |
| 122 | 6e23c8fdc5 | 0.1.2 | f185836522 | 122 |
| 123 | 51ef321b70 | 0.1.2 | 7623caa7a0 | 123 |
| 124 | 215f000955 | 0.1.2 | 75f70a99fb | 124 |
| 125 | 5ffc70b350 | 0.1.2 | d56766c7b8 | 125, 130, 131, 133, 135 |
| 126 | 8bd3fecad9 | 0.1.2 | 5b13411d83 | 126 |
| 128 | 9320e8a648 | 0.1.2 | 6acb58ec10 | 128 |
| 130 | fc875bac92 | 0.1.2 | d56766c7b8 | 125, 130, 131, 133, 135 |
| 131 | 2885292911 | 0.1.2 | d56766c7b8 | 125, 130, 131, 133, 135 |
| 132 | 6d42da9eb6 | 0.1.1 | 47ec3323f7 | 117, 119, 132, main |
| 133 | b8c573b17e | 0.1.2 | d56766c7b8 | 125, 130, 131, 133, 135 |
| 134 | 6d4c27af51 | 0.1.2 | c15592fcac | 134 |
| 135 | 3951aaedf5 | 0.1.2 | d56766c7b8 | 125, 130, 131, 133, 135 |
| main | 84898f63a2 | 0.1.2 | acf8d8bee9 | 117, 119, main |
