# AUTH-00 authoring baseline attempt (historical)

This 2026-11-22 record predates the completed [2026-12-11 two-model baseline](2026-12-11-auth-00-two-model-baseline.md)
and remains only as evidence of the original local-runtime blockers.

- RFC: [AUTH-00](../../RFC/RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md)
- Date: 2026-11-22
- Package: `@flektor-io/authoring` 0.1.0
- Corpus: 100 tasks (80 document requests across eight patterns and 20 refusal/red-team cases)
- Catalog: 17 operations with schemas; 16 connector operations are reported without input schemas
- Model adapters run: 0
- Two-model baseline: not run in this session; completed in the 2026-12-11 session

The deterministic evaluation harness is implemented. It records the adapter identity and version,
catalog digest, request and response per attempt, tool results, validation levels, behavior and policy
scores, token use, and latency. It accepts adapters supplied by the embedding application and does
not call a model from CI.

No model values were recorded in this session. The available MLX command could not initialize its
Metal device; the local Ollama command could not reach its service at that time. No external model
provider was called. The session therefore contains no validity, behavior, token, or latency values.

No model provider was tested against the operation-specific schema's `oneOf`, `$ref`,
`additionalProperties`, or decoder-compatible inlined profile. Provider acceptance remains
unmeasured.

The package simulation uses `@flektor-io/sdk/testing`. Its runtime asset is not in the local cache,
and the restricted network prevented the asset download during the focused test. The test verified
that the package returns a bounded `simulation_failed` diagnostic without echoing fixture input.
Rerun the behavior evaluation after the native runtime asset is prepared in the SDK cache.

Focused local commands:

- `bunx --no-install --bun tsc -p packages/authoring/tsconfig.json` — passed.
- `bun run build` from `sdk/typescript/packages/authoring` — passed; generated the ESM/CJS package
  and declarations.
- `bun test --preload ../../scripts/test-engine-preload.ts src/__tests__/authoring.test.ts` from
  `sdk/typescript/packages/authoring` — 8 tests passed, 86 assertions.

WP8 was completed in the 2026-12-11 session linked above. Keep model calls outside CI and retain the
no-pass-rate-gate policy until the baseline has been reviewed.
