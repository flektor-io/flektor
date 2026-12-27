# Get started with TypeScript

Use this guide to set up a standalone TypeScript project when the SDK and your platform's runtime
are listed as published in [release availability](../reference/release-availability.md).
To build the SDK from a checkout and run a workflow with approval and compensation, follow the
[order fulfillment walkthrough](../../examples/order-fulfillment/README.md#run-it-in-memory).

The same program runs in Bun or in Node.js. Choose one; neither needs the other.

| Path | You need | You run |
| --- | --- | --- |
| [Bun](#run-it-with-bun) | Bun 1.4 or newer | `bun run src/main.ts` |
| [Node.js](#run-it-with-nodejs) | Node.js 22.13 or newer | `node src/main.mjs` |
| [Build for Node.js](#build-it-for-nodejs) | Both | `npm run build`, then `npm start` |

## Write the program

Create an empty directory and copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) into it.
All commands below run from that directory. Save this program as `src/main.ts` for Bun, or as
`src/main.mjs` for Node.js. It starts a managed Host, runs an order, and closes the session even if a
step fails:

<!-- run -->
```typescript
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

The scope names the organization, project, and environment. It is required.

## Run it with Bun

Install the SDK from the registry, then run the file. There is no build step:

```sh
bun add @flektor-io/sdk
bun run src/main.ts
```

The expected output is `{"orderId":42,"status":"processed"}`, and the process exits with status 0.

## Run it with Node.js

```sh
npm init --yes
npm install @flektor-io/sdk
node src/main.mjs
```

The output is the same.

The managed Host runs locally in memory and needs no database. Its state is lost when the process ends.
If the message says that a runtime package is not installed, install again without
`--omit=optional`. See the [SDK runtime requirements](../../sdk/typescript/packages/sdk/README.md#native-runtime-payloads-and-cache)
for supported platforms and payload behavior.

## Build it for Node.js

The [example project](../../examples/quickstart/typescript/) contains the same program as
`src/main.ts`, so you can add types. From `examples/quickstart/typescript`:

```sh
npm install
npm run build
npm start
```

The output is the same. Bun only builds the example here; Node.js runs it.

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/typescript/README.md), or [deploy with PostgreSQL](../guides/production.md).
