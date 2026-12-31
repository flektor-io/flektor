# TypeScript order consumer

Use the [shared workflow](../../../../../examples/quickstart/workflow.yaml) and the current [consumer](../../../../../examples/quickstart/typescript/src/main.ts). Run from the matching quickstart project. Both versions must produce the [same order](../../../../../examples/quickstart/expected.json).

## Current raw API

```ts
import { readFile } from 'node:fs/promises';
import { Flektor, Workflow } from '@flektor-io/sdk';

const source = await readFile(new URL('../workflow.yaml', import.meta.url), 'utf8');
const workflow = Workflow.fromYAML(source);
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'quickstart',
    environment: 'development',
  },
});

try {
  const registration = await app.register(workflow);
  const result = await app.run(registration, { orderId: 42 });
  console.log(JSON.stringify(result.output));
} finally {
  await app.close();
}
```

## Proposed typed consumer

Place the module next to main.ts after 27A and type-check before execution. The negative
case is unreachable at runtime and must fail type checking without the directive.

```ts
import { readFile } from "node:fs/promises"
import { Flektor, Workflow, type InputCodec, type OutputCodec } from "@flektor-io/sdk"
type Order = { orderId: number }
type Processed = Order & { status: "processed" }
const input: InputCodec<Order> = {
  encode({ orderId }) {
    if (!Number.isSafeInteger(orderId) || orderId < 0 || orderId > 4294967295)
      throw new RangeError("Invalid order ID")
    return { orderId }
  }
}
const output: OutputCodec<Processed> = {
  decode(value) {
    if (!value || typeof value !== "object" || Array.isArray(value) ||
        typeof value.orderId !== "number" || value.status !== "processed")
      throw new TypeError("Invalid processed order")
    input.encode({ orderId: value.orderId })
    return { orderId: value.orderId, status: value.status }
  }
}
const source = await readFile(new URL("../workflow.yaml", import.meta.url), "utf8")
const app = await Flektor.create({
  scope: { organization: "acme", project: "quickstart", environment: "development" }
})
try {
  const orders = await app.registerTyped(Workflow.fromYAML(source), { input, output })
  if (false) {
    // @ts-expect-error boolean IDs are invalid
    await orders.run({ orderId: false })
  }
  const result = await orders.run({ orderId: 42 })
  if (result.status !== "succeeded") throw result.raw.error ?? new Error("Order failed")
  console.log(JSON.stringify(result.output))
} finally {
  await app.close()
}
```

Repeat with a scoped remote client and a managed PostgreSQL Host. Save executionId and runId
before replacing the Host, reconnect and recover using the same scope. For an invalid output
assert one start and an error at output decoding. For a rejected order record zero decoder calls.
Test async shutdown separately with a deliberately failing close and preserve primary failures.

## Custom sink with a bundled connector

Current import paths. Use the public runtime entry point for port types. Select a bundled
connector by name separately from the custom adapter. A service-capable build is required.

```ts
import { Flektor, Workflow } from "@flektor-io/sdk"
import type { RuntimeEventSink } from "@flektor-io/sdk/runtime"

export async function observe(source: string) {
  let seen = 0
  const runtimeEventSink: RuntimeEventSink = { emit() { seen++ } }
  const app = await Flektor.create({
    scope: { organization: "acme", project: "quickstart", environment: "development" },
    connectors: [{ name: "data-validation" }],
    adapters: { observability: { runtimeEventSink } }
  })
  try {
    const registration = await app.register(Workflow.fromYAML(source))
    await app.run(registration, { orderId: 42 })
  } finally {
    await app.close()
  }
  if (seen === 0) throw new Error("Missing runtime events")
  return seen
}
```

Registration of data-validation alone establishes no validation behavior. Run its catalog
fixture separately, assert the nested path on failure and repeat with the connector omitted.
Use runtimeEventSink for observation only. A successful callback cannot acknowledge a durable
job. Verify owned and borrowed adapters separately in 18C.

## Proposed strict storage selection

```ts
import { defineHostOptions, preflightHostOptions } from "@flektor-io/sdk"
const host = defineHostOptions({
  durability: {
    backend: "postgres",
    connection: { type: "secret_ref", ref: "orders-db" },
    base: "standard",
    modules: ["visibility"]
  },
  visibility: {
    cursorKey: { type: "secret_ref", ref: "orders-cursor" },
    scopes: [{ organization: "acme", namespace: "quickstart", environment: "development" }]
  }
})
const report = preflightHostOptions(host)
if (report.findings.length) throw new Error("Host preflight failed")
```

Provide references through the selected resolver. Use the scope's project as the wire namespace.
For missing references, assert a field path and no credential material. Separate structural
validation from the actual connection test and verify query readiness before relying on search.
