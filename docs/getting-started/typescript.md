# Get started with TypeScript

Use this guide to set up a standalone TypeScript project when the SDK and your platform's runtime
are listed as published in [release availability](../reference/release-availability.md).
To build the SDK from a checkout and run a workflow with approval and compensation, follow the
[order fulfillment walkthrough](../../examples/order-fulfillment/README.md#run-it-in-memory).

Public npm installation is pending release. Until then,
[run this guide with local candidate artifacts](#run-it-with-local-candidate-artifacts).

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

This is a registry command, pending publication. Install the SDK from the registry, then run the file. There is no build step:

```sh
bun add @flektor-io/sdk
bun run src/main.ts
```

The expected output is `{"orderId":42,"status":"processed"}`, and the process exits with status 0.

## Run it with Node.js

These are registry commands, pending publication:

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
`src/main.ts`, so you can add types. Its `package.json` names the registry version, so `npm install`
is pending publication. From `examples/quickstart/typescript`:

```sh
npm install
npm run build
npm start
```

The output is the same. Bun only builds the example here; Node.js runs it.

## Run it with local candidate artifacts

Use this path until the packages are published. It was verified on Linux x64 with glibc. A builder
packs two files from a checkout: the SDK and the native runtime package of the target. The consumer
project then needs only those files, Node.js or Bun, and access to the npm registry for the
third-party dependencies. It needs no checkout and no Rust.

### Build the artifacts

The builder needs Git, Python 3.11 or newer, the toolchain of
[`rust-toolchain.toml`](../../rust-toolchain.toml) through rustup, `protoc`, Bun 1.4 or newer and
Node.js 22.13 or newer with npm. From the repository root, install the pinned Wasm tools once, then
build:

```sh
scripts/toolchain/install_wasm_bindgen.sh
scripts/toolchain/install_binaryen.sh
export PATH="$PWD/.tools/wasm-bindgen-0.2.130:$PWD/.tools/binaryen-133/bin:$PATH"
python3 scripts/internal/verify_quickstarts.py --languages typescript
export FLEKTOR_ARTIFACTS="$PWD/target/quickstarts/artifacts"
(cd sdk/typescript/packages/runtime-linux-x64-gnu && npm pack --pack-destination "$FLEKTOR_ARTIFACTS/typescript")
```

The verifier builds the packages, runs this quickstart outside the repository and ends with
`verified quickstart: typescript`. Each run of the verifier replaces the artifact directory, so name
all the languages that you need in one run.

### Run the consumer

Create an empty directory outside the checkout. Add `workflow.yaml` and the program as `src/main.ts`
for Bun or `src/main.mjs` for Node.js. Set `FLEKTOR_ARTIFACTS` to the artifact directory. With
Node.js:

```sh
npm init --yes
npm install \
  "$FLEKTOR_ARTIFACTS/typescript/flektor-io-sdk-0.1.0.tgz" \
  "$FLEKTOR_ARTIFACTS/typescript/flektor-io-runtime-linux-x64-gnu-0.1.0.tgz"
node src/main.mjs
```

With Bun:

```sh
bun add \
  "$FLEKTOR_ARTIFACTS/typescript/flektor-io-sdk-0.1.0.tgz" \
  "$FLEKTOR_ARTIFACTS/typescript/flektor-io-runtime-linux-x64-gnu-0.1.0.tgz"
bun run src/main.ts
```

The expected output is `{"orderId":42,"status":"processed"}` and the exit status is 0, which includes
a clean session close. To return to the registry after publication, delete `package.json`, the lock
file and `node_modules`, then use the registry commands.

If this shorter path fails, run the verifier command again. It is the supported check of the same
program.

## Diagnose a failure

The managed Host needs the native payload, but no token and no server. The last two failures occur
only with `Flektor.connect`:

| What you see | Cause | Remedy |
| --- | --- | --- |
| `NATIVE_BRIDGE_LIBRARY_MISSING`, "is not installed" | The native runtime package is absent | Install its packed file again, or without `--omit=optional` after publication |
| Code `16`, "the server rejected the credentials of this connection" | The server rejects the token | Send the token that the server expects |
| Code `14`, "RPC transport failed" | No server answers at the endpoint | Start the server and check the address |

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/typescript/README.md), or [deploy with PostgreSQL](../guides/production.md).
