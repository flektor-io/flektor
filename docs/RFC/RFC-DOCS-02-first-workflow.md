# RFC DOCS-02 · Make the first workflow reproducible in both SDKs

**Proposed · P2 · Quickstart and SDK maintainers**

## Context and problem

Flektor's [Rust starter](../getting-started/rust.md) and
[TypeScript starter](../getting-started/typescript.md) use the same
[order workflow](../../examples/quickstart/workflow.yaml). Both create a scoped session,
register a workflow, run an order and close resources. The
[TypeScript example](../../examples/quickstart/typescript/package.json) uses Bun to build
and Node to execute. The Rust starter requests testing alongside runtime. Consumers
need to distinguish a registry installation from a source-checkout exercise.

## Starting point and prerequisites

**First task** — Run the shared order from a clean directory.

- Use the verified minimal consumer profiles from [SDK-13](RFC-SDK-13-consumer-profiles.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Use the verified availability of each SDK and target. For a deferred package give
   an explicitly labeled checkout route or mark the registry route pending. Document
   actual prerequisites, supported versions and the directory for every command.
2. Provide a minimal Node JavaScript path using the supported SDK import without a
   separate transpiler if clean testing confirms it. Keep a second TypeScript project
   for types and builds. Use verified minimal Rust features. Supply all files or one
   runnable example project. Never reference an undefined workflow source variable.
3. Keep explicit organization, project and environment. Show successful shutdown even
   after registration or execution failure. Include expected output and explain that
   process-local state can be lost. Link testing, remote connection and durable setup.
4. Keep the workflow fixture canonical. Automate execution of the displayed instructions
   or extract them from tested examples so a command change cannot silently drift.

## Acceptance criteria

From clean supported environments capture install, build, run and exit status. Assert
the output object contains orderId 42 and status processed, and the process exits
without leaked resources. Check missing workflow, unsupported native target and failed
startup diagnostics. Record time to first result separately from toolchain installation.

## Scope and rollback

Keep the working full examples until replacements pass. Never relax artifact validation,
scope requirements or shutdown handling for brevity. Leave unavailable registry paths
clearly labeled. No new SDK convenience API is required.

## Verification and handoff

Use clean packaged consumers and the affected SDK test suites. For Rust changes run
`bash ./scripts/check.sh fast <package>` and focused tests. Run API, contracts and
generated suites as applicable. Verify TypeScript declarations and actual runtime use.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
