# TypeScript facade specification

[Guide](../README.md) · [session](../../../../sdk/typescript/packages/sdk/src/session.ts) · [consumer](../examples/typescript/README.md)

Proposed declarations for 0.2.0. Export the types and helpers through @flektor-io/sdk.
Keep kernel helpers under @flektor-io/sdk/kernel. Use type-only imports for contracts and
avoid loading optional peers or native binaries on import. Test strict ESM and CJS consumers
with no workspace aliases, skipLibCheck disabled and exactOptionalPropertyTypes enabled.

## Typed registration

```ts
interface InputCodec<I> { encode(value: I): JsonValue }
interface OutputCodec<O> { decode(value: JsonValue): O }
type TypedOutcome<O> =
  | { status: "succeeded", output: O, raw: ExecutionResult }
  | { status: Exclude<ExecutionStatus, "succeeded">, raw: ExecutionResult }
interface TypedWorkflow<I, O> {
  readonly registration: WorkflowRegistration
  run(input: I, options?: StartOptions): Promise<TypedOutcome<O>>
  start(input: I, options?: StartOptions): Promise<TypedHandle<O>>
}
interface TypedHandle<O> {
  readonly raw: ExecutionHandle
  result(): Promise<TypedOutcome<O>>
  close(): Promise<void>
}
interface TypedRegistration {
  registerTyped<I, O>(definition: WorkflowDefinition, codecs: {
    input: InputCodec<I>, output: OutputCodec<O>
  }): Promise<TypedWorkflow<I, O>>
}
```

Implement on managed, scoped and remote sessions. Infer I from encode and O from decode.
Do not infer a business type from a string ID. Validate encoded JSON before any start, including
nested non-finite numbers, cycles and unsafe integers. Use explicit strings for exact decimals
and out-of-range integers in the business schema. Keep revision as bigint. Never silently
coerce it to a JS number. A codec may reject null, but a missing output must fail before decode.
Bind scope through the private session and returned handle. Compare workflow ID and version.
Map legacy completed to succeeded in the wrapper only. Keep raw.status unchanged. No public
decode(result) accepts an unrelated execution. See [provenance](../decisions.md#typed-execution). Keep raw access on failure and status narrowing
without casts. Reject thenables from synchronous codecs. See [Rust parity](rust-api.md).

## Start and definition-load deadlines

`StartOptions` is public through `@flektor-io/sdk` and its `runtime` subpath. This interface fragment
shows the two deadline fields; their meanings must remain separate in the runtime request:

```ts
interface StartOptions {
  readonly timeoutMs?: number // shorter workflow timeout override; sent to the runtime
  readonly definitionLoadTimeoutMs?: number // local wait only; 1–30,000 ms, default 30,000
  readonly signal?: AbortSignal // cancels this caller's wait, not the shared loader or workflow
}

await app.start(ref, input, {
  definitionLoadTimeoutMs: 250,
})
```

Validate `definitionLoadTimeoutMs` as a finite integer from 1 through 30,000 before runtime or
loader I/O. Omission means 30,000 ms. Each waiter gets its own deadline beginning when it attaches;
one waiter's deadline rejects only that start with retryable
`FLEKTOR.HOST.WORKFLOW_LOAD_FAILED`. Its abort signal rejects only that start with `CANCELLED`.
The shared definition-load generation separately has a fixed 30,000 ms ceiling from creation.
Never include `definitionLoadTimeoutMs` in `StartExecutionRequest` or use `timeoutMs` to bound the
loader.

## Strict configuration

Generate a companion type using the existing [wire definitions](../../../../sdk/typescript/packages/sdk/src/host-options-types.generated.ts).
Use these constraints before combining with the other Host options. Exclude the existing
durability and section keys from the permissive parent before intersecting.

```ts
type Volatile = {
  durability?: { backend: "stateless", connection?: never, modules?: never }
  secrets?: HostSecretsOptions
  identity?: HostIdentityOptions
} & { [K in Exclude<keyof HostAdapterSections, "identity" | "secrets">]?: never }
type Durable = HostAdapterSections & {
  durability: HostDurabilityOptions & { backend: "postgres", connection: HostSchemaSecretRef }
}
type StrictStorage = Volatile | Durable
declare function defineHostOptions<const T extends StrictHostOptions>(
  options: T
): T
declare function preflightHostOptions(options: unknown): HostPreflightReport
```

Define StrictHostOptions as the remaining parent fields plus StrictStorage. Reject unknown keys
at runtime even when structural typing permits them. Enforce the custom jobQueue/jobConsumer
pair on custom bundles only. The built-in Kafka section configures its own consumer. Validate
computed module closure at runtime. Return findings in section order with safe paths, required
capabilities and profile. Keep old wire input accepted by existing entry points.

## Other public changes

- 15B adds optional commandId and expectedRevision (bigint) to handle.control options. Add
  executions.control(execution, action, options) returning the existing receipt shape and
  use controlReceipt(execution, commandId) on ambiguous delivery. Preserve generated IDs.
- 16A exposes readonly artifacts on both session forms. Delegate to the scoped worker and
  preserve its cancellation and close checks. Public consumers must not import runtime internals.
- 17B adds synchronous expression helpers returning JsonValue and an object-only completion
  helper. Test Promise, primitive completion and wrong arity as negative fixtures. Continue
  allowing async external operations. Never use the synchronous helper for network access.
- 23A adds workflowTagHistory(query), setRolloutPolicy(policy, options) and
  executions.repin(execution, expectedRevision: bigint, commandId: string). Reuse existing
  low-level RPCs and typed receipts. No conversion of absent fields into empty strings.
- 26A adds the contractCategory(error) function and typed delivery guidance. Narrow caught unknown values before
  reading properties. Preserve existing generic JSON and explicit low-level paths.

## Preflight phases

The pure preflightHostOptions helper returns a HostPreflightReport with readonly findings
(code, path and optional capability) and requiredCapabilities. The required async static
Flektor.preflight(options) in RFC 0024 additionally resolves target and package metadata,
returns the same fields plus missing, selectedProfile and target, and never starts a Host.
Use an explicit remote connection only when configured by the application. Never forward
local provider secrets to a remote server.
