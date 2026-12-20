# Internal TypeScript Kernel package

This is the private workspace package for the host-free `kernel.v1` interpreter. It is not
published separately; its API is bundled into the public `@flektor-io/sdk/kernel` subpath. The
package build bundles the WebAssembly runtime and has no npm runtime dependencies. The application
owns all external operations, network access, storage, secrets, and cancellation of its own side
effects. The generated Wasm package and its conformance and footprint gates are validated as
internal build outputs.

## Security reports

Email vulnerability reports to [dylanbarbona97@gmail.com](mailto:dylanbarbona97@gmail.com) with the
subject `Flektor security report`. Please do not disclose vulnerability details in a public issue.

The internal package exposes a synchronous step API, a bounded async runner for the same `DefinedHostOperator`
objects used by `@flektor-io/sdk`, and standalone expression helpers that do not use `eval`.
Definition and run handles have explicit, idempotent `dispose()` methods.

```ts
import { compileDefinition, runToCompletion } from '@flektor-io/sdk/kernel';
import { defineHostOperator } from '@flektor-io/sdk';

const lookup = defineHostOperator({
  kind: 'APP.CUSTOMER:LOOKUP',
  version: '1.0.0',
  inputSchema: { type: 'object' },
  outputSchema: { type: 'object' },
  effect: 'idempotent',
  summary: 'Look up a customer',
  example: { id: 'customer-42' },
  async run(input, context) {
    return { id: input.id, invocation: context.invocationId };
  },
});

const definition = await compileDefinition(workflow, { operators: [lookup] });
try {
  const result = await runToCompletion(
    definition,
    { id: 'customer-42' },
    {
      executionId: 'request-42',
      now: new Date(),
    },
  );
  console.log(result);
} finally {
  definition.dispose();
}
```

For a workflow that declares an application function, pass its synchronous implementation when
compiling the definition:

```ts
const definition = await compileDefinition(workflow, {
  operators: [lookup],
  functions: {
    'app.double': { version: '1', args: 1, fn: (value) => Number(value) * 2 },
  },
});
```

The workflow must declare the same function name, version, and argument count. A function callback
must return a JSON value synchronously; Promise results fail with
`FLEKTOR.KERNEL.FUNCTION_ASYNC`. Represent exact decimal values as strings. `run.inspect()` reports
invocation counts by function name. Keep callbacks pure and fast because the kernel cannot interrupt
a synchronous callback.

The first profile rejects retries, workflow timeouts, persistence, `@secret`, and Host lifecycle
features. See the [versioned `kernel.v1` profile](https://flektor.io/contracts/1.0.0/profiles/kernel.v1.json)
for accepted operations and limits. The package's generated Wasm artifact, cross-platform
conformance, size budget, and performance evidence must pass before publication. Use a Flektor Host
for durable or long-running workflows.
