# TypeScript quickstart

Check [release availability](../../../docs/reference/release-availability.md) for the SDK and your
native runtime. To build from a checkout, use the
[order fulfillment walkthrough](../../order-fulfillment/README.md#run-it-in-memory).

With Bun 1.4 or newer, run `bun install` and `bun run src/main.ts` from this directory to execute the
shared order workflow. To build it for Node.js 22.13 or newer, run `npm install`, `npm run build`, and
`npm start`. Run `npm test` to exercise
the engine-backed test session with manual time, a mocked payment, retries, and compensation.

See the [step-by-step quickstart](../../../docs/getting-started/typescript.md) for the program
and expected result.

The packages are not published yet, so this project does not resolve from a registry. Follow
[run it with local candidate artifacts](../../../docs/getting-started/typescript.md#run-it-with-local-candidate-artifacts)
in a copy of this directory outside the checkout. The expected output is
`{"orderId":42,"status":"processed"}`.
