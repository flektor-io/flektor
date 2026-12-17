# TypeScript quickstart

Install the published `@flektor-io/sdk` package, then run `npm install`, `npm run test`,
`npm run build`, and `npm start` from this directory. The example uses the stateless managed Host
and needs no external service at runtime.

The Host retains terminal executions in memory for five minutes and at most 256 executions by
default for brief `get`, timeline, and trace diagnostics. This window is not durable storage.

The shared `workflow.yaml` maps an order identifier, sets its status, and returns the result. The
`src/testing.test.js` example uses `TestSession` to advance a five-second delay without sleeping,
retry a mocked payment, and check compensation and trace fields.
