# Get started with TypeScript

## Requirements and installation

Install Node.js 22.13 or newer or Bun 1.4 or newer. Add the published SDK package:

```sh
npm install @flektor-io/sdk
```

Copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) into the project root. The complete
program parses it, creates a managed Host, registers the workflow, runs an order, and closes the
session:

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

Build and run the project with `npm run build` and `npm start`. The expected output is
`{"orderId":42,"status":"processed"}`. The managed Host is stateless by default and does not
require a database for this example. It retains terminal executions in memory for five minutes and
at most 256 executions by default for brief `get`, timeline, and trace diagnostics. This is not
durable storage. The universal `@flektor-io/sdk` package embeds verified runtime archives for every
released target and profile. Local Host startup needs no network after npm installation. Linux
requires glibc 2.28 or newer; macOS requires version 15.0 or newer on Apple Silicon. See the
[`@flektor-io/sdk` native archive guide](../../sdk/typescript/packages/sdk/README.md#native-runtime-archives-and-cache)
for staged assets, offline use, and cache locations.

The quickstart project also includes an engine-backed workflow test. Run `npm run test` to exercise
virtual time, mocked operator replies, retry trace entries, and compensation. It uses the packaged
native Core bridge and does not test durable recovery.

For container builds, you can prepare a verified runtime archive during the image build and select
the staged directory explicitly:

```sh
npx flektor runtime prepare
npx flektor runtime prepare --target <target-triple> --output ./flektor-runtime
```

Set `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=./flektor-runtime` in the runtime environment to select the
staged archive. Without this setting, the SDK uses the archive embedded in its package.

To use a remote Host instead, replace `Flektor.create({ scope })` with
`Flektor.connect({ endpoint, token, scope })`; every session requires an explicit organization,
project, and environment. `session.withScope({ project, environment })` derives another view in the
same organization.

## PostgreSQL durability

PostgreSQL is the only durable backend in Flektor 1.0. Run the explicit schema migration before
starting a durable Host:

```sh
flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL
flektorctl storage status postgres --connection-ref env:FLEKTOR_DATABASE_URL
```

Configure the Host with a secret reference; the database URL remains in the environment and is not
embedded in Host options:

```typescript
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'quickstart',
    environment: 'production',
  },
  durability: {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema: 'flektor',
  },
});
```

Set `FLEKTOR_DATABASE_URL` in the runtime environment before starting the Host. PostgreSQL 16 or
later is required by the 1.0 durable-production profile. Availability, backups, and recovery depend
on the operator's PostgreSQL topology and tested restore procedure.
