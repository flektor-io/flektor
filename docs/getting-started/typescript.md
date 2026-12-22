# Get started with TypeScript

**Availability.** Bun is the primary consumer. Public npm installation is pending release.
This example currently uses a mixed toolchain. It does not demonstrate independent Bun-only
or Node.js-only installation. See the [SDK guide](../../sdk/typescript/README.md).

## Requirements and installation

Install Node.js 22.13 or newer and Bun 1.4 or newer. Bun builds the example and Node.js runs it.
From `examples/quickstart/typescript`, install the SDK dependency listed in
[`package.json`](../../examples/quickstart/typescript/package.json):

```sh
npm install
```

Copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) into the project root and save
this program as `src/main.ts`. It starts a managed Host, runs an order, and closes the session:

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

Run `npm run build` and `npm start` from the project root. The expected output is
`{"orderId":42,"status":"processed"}`. The managed Host runs locally in memory and needs no database.
See the [SDK runtime requirements](../../sdk/typescript/packages/sdk/README.md#native-runtime-payloads-and-cache)
for supported platforms and payload behavior.

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/typescript/README.md), or [deploy with PostgreSQL](../guides/production.md).
