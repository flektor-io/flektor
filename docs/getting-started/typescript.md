# Get started with TypeScript

**Availability.** Public npm installation is pending release. Until then, build the packages from a
checkout as described in the [local setup guide](../development/contributor-path.md). Commands marked
as registry commands work only after publication.

There are two ways to run the same program. Start with Node.js alone; add Bun when you want a build
step.

| Path | You need | You run |
| --- | --- | --- |
| [Node.js alone](#run-it-with-nodejs) | Node.js 22.13 or newer | `node src/main.mjs` |
| [Build with Bun](#build-it-with-bun) | Node.js 22.13 or newer and Bun 1.4 or newer | `npm run build`, then `npm start` |

## Write the program

Create an empty directory and copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) into it.
All commands below run from that directory. Save this program as `src/main.mjs`. It starts a managed
Host, runs an order, and closes the session even if a step fails:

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

## Run it with Node.js

Install the SDK from the registry, then run the file. There is no build step:

```sh
npm init --yes
npm install @flektor-io/sdk
node src/main.mjs
```

The expected output is `{"orderId":42,"status":"processed"}`, and the process exits with status 0.

The managed Host runs locally in memory and needs no database. Its state is lost when the process ends.
See the [SDK runtime requirements](../../sdk/typescript/packages/sdk/README.md#native-runtime-payloads-and-cache)
for supported platforms and payload behavior.

## Build it with Bun

The [example project](../../examples/quickstart/typescript/) contains the same program as
`src/main.ts`, so you can add types. From `examples/quickstart/typescript`:

```sh
npm install
npm run build
npm start
```

The output is the same. Bun only builds the example here; Node.js runs it. Running the SDK in Bun alone
is a separate check that is still pending.

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/typescript/README.md), or [deploy with PostgreSQL](../guides/production.md).
