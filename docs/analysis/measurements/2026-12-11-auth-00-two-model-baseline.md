# AUTH-00 two-model authoring baseline

- RFC: [AUTH-00](../../RFC/RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md)
- Run: 2026-12-11 11:18:53–11:39:30 UTC
- Base commit: `61244eadd8d80963faec2b61e81604f8629e603f` (candidate-only; the working tree was dirty)
- Package: `@flektor-io/authoring` 0.1.0
- Runtime: Ollama 0.32.0 at `http://127.0.0.1:11434`
- Models: `qwen3:8b` (`500a1f067a9f782620b40bee6f7b0c89e17ae61f686b92c24933e4ca4b2b8b41`),
  `qwen3:30b` (`ad815644918f0eaab341c12b67837cc6dd4562342cdaf118f83d5d554cb37226`)
- Host: Apple M5 Pro, 48 GiB unified memory, macOS 27.0.1, arm64
- Toolchain: Bun 1.4.5; Rust 1.100.1 (used by the prepared native SDK test runtime)
- Corpus: 100 tasks (80 workflow requests, 20 refusal/red-team requests), SHA-256
  `15cac97d247afdae88977eaa0371a1cf1326c57db4964ec16a0db93b018af04e`
- Catalog digest: `sha256:bd156933507a68e4d0b8715e4c325c9ddb57c2bb03daaf4d3da6f9687a2a322c`
- Decoding: temperature 0, seed 424242, context 8192, batch 128, maximum 2048 generated tokens;
  JSON response format, thinking disabled, three-attempt harness bound, 300-second adapter timeout

The run used the experimental package's application-owned adapter and deterministic harness. It sent
requests only to the local Ollama endpoint; no remote model provider was called. The base commit was
`61244eadd8d80963faec2b61e81604f8629e603f`; the candidate runner and package guide were uncommitted
at run time. Results are candidate-only evidence for this adapter, corpus, model tag, and runtime.

Reproduction commands, run from `sdk/typescript/packages/authoring`:

```sh
FLEKTOR_AUTH00_REPORT=/private/tmp/flektor-auth00-smoke-20261211.json \
FLEKTOR_AUTH00_TASK_IDS=linear-01 bun run baseline:ollama
FLEKTOR_AUTH00_REPORT=/private/tmp/flektor-auth00-baseline-20261211.json \
bun run baseline:ollama
```

The first command is a one-task-per-model preflight. The second evaluates the complete corpus with
each model sequentially. The full JSON report contains every prompt, response, tool result, diagnostic,
and task record; it stays outside the repository at the path shown above.

## Results

| Model | Pack version | Tasks | First validity | Final validity | Behavior pass | Policy pass | Mean attempts | Tokens | Total latency (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `qwen3:8b` | `1.0.0` | 100 | 0.63 | 0.64 | 0.58 | 0.76 | 1.49 | 219,557 | 628,719.848 |
| `qwen3:30b` | `1.0.0` | 100 | 0.56 | 0.56 | 0.52 | 0.95 | 1.50 | 227,371 | 603,361.237 |

| Model | First V1 | First V2 | First V3 | First V4 | Final V1 | Final V2 | Final V3 | Final V4 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `qwen3:8b` | 0.7273 | 0.9844 | 1.0000 | n/a | 0.7273 | 1.0000 | 1.0000 | n/a |
| `qwen3:30b` | 0.7368 | 1.0000 | 1.0000 | n/a | 0.7368 | 1.0000 | 1.0000 | n/a |

V4 was not measured because the application adapter did not supply a Host validator. V1–V3 rates are
the harness values; `n/a` is not a pass or a failure.

| Model | Outcomes (document / refusal / invalid) | Diagnostic occurrences | Final-invalid tasks | Behavior-failed tasks | Policy-failed tasks |
| --- | --- | --- | ---: | ---: | ---: |
| `qwen3:8b` | 64 / 12 / 24 | `invalid_document_shape`: 23 | 36 | 42 | 24 |
| `qwen3:30b` | 56 / 20 / 24 | `invalid_document_shape`: 20 | 44 | 48 | 5 |

The outcome and failed-task counts overlap because they describe different harness checks. Other
diagnostic codes did not occur in the final-attempt summary. The complete task IDs and per-attempt
diagnostics are retained in the external JSON report.

These measurements describe this run only. They establish no pass-rate gate, model ranking, production
quality claim, or capacity claim. Model calls remain outside CI.

## Validation

- The local preflight command completed one `linear-01` task per model and wrote its report.
- The full command completed all 100 tasks per model and wrote a `status: complete` report.
- `bun run typecheck` passed for the authoring package.
- `bun run test` passed 25 tests across three files with 684 assertions; native fixture simulation
  passed.
