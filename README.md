# Flektor

**Workflows that live inside your application and survive its restarts.**

Flektor is an embeddable workflow engine for TypeScript and Rust. You describe the steps, and
Flektor runs them in order or in parallel, retries what fails, waits for people and events, and
undoes work when a later step cannot finish. Start in memory with no other service. Add PostgreSQL
when an execution must outlive the process.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/order-workflow-dark.svg">
  <img src="docs/assets/order-workflow-light.svg" alt="An order is priced. Stock and risk run in parallel. Expensive or risky orders wait for a person. The charge retries, and the order ships. If a later step fails, the payment is refunded and the stock is released.">
</picture>

> **Pre-release · 0.1.0 is a candidate.** The source is public under the [MIT License](LICENSE). The npm
> packages, the signed downloads, and the crates are pending. Use a checkout for now, and read the
> [release checklist](docs/releasing/README.md) before you rely on registry installs.

[See it run](#see-it-run) · [Crash recovery](#stop-the-process-and-continue) ·
[What you can build](#what-you-can-build) · [Get started](#get-started) ·
[How it works](#how-it-works) · [Documentation](#learn-and-contribute)

## See it run

The diagram is a real program: an online shop that takes an order. Every step feeds a later one.

- The **price** comes from the items, not from the caller.
- **Stock and risk** run at the same time. An order of 1,000 or more, or a risk of 70 or more, waits for a
  **person**, for up to a day. Every other order goes straight to the payment.
- The **payment** retries when the provider is down.
- If the person rejects the order, or no courier can ship it, Flektor undoes what was done: it
  **refunds** the payment and **releases** the stock.

The [workflow](examples/order-fulfillment/workflow.yaml) holds those rules. These are its most interesting
parts:

```yaml
nodes:
  - id: "reserve_stock"
    operation: "APP.INVENTORY:RESERVE"
    input: { orderId: "@event.orderId", items: "@event.items" }
    compensateWith: "release_stock"

  - id: "decide"
    operation: "core.mapping"
    input:
      needsReview:
        $any:
          - { $gte: ["@node.price.output.total", 1000] }
          - { $gte: ["@node.score_risk.output.score", 70] }

  - id: "charge"
    operation: "APP.PAYMENT:CHARGE"
    input: { customer: "@event.customer", total: "@node.price.output.total" }
    compensateWith: "refund"
    acknowledgeDuplicateEffects: true
    retries: { maxAttempts: 4, backoffMs: 500, backoffMultiplier: 2, onMaxAttempts: "fail" }

edges:
  - from: { all: ["reserve_stock", "score_risk"] }
    to: "decide"
  - from: "decide"
    to: "review"
    when: { $eq: ["@node.decide.output.needsReview", true] }
```

The steps are functions of your application. This one calls your payment provider:

```typescript
const charge = defineHostOperator({
  kind: 'APP.PAYMENT:CHARGE',
  summary: 'Charge the customer',
  version: '1.0.0',
  effect: 'idempotent_by_key',
  inputSchema: { type: 'object' },
  outputSchema: { type: 'object' },
  example: {},
  run: (input, context) => payments.charge(input, { idempotencyKey: context.effectKey }),
});
```

One request starts the order. Hours later, another request brings the decision of the person:

```typescript
const execution = await app.start(registration, {
  orderId: 'order-42',
  customer: 'ada',
  items: [
    { sku: 'monitor', quantity: 1, price: 890 },
    { sku: 'keyboard', quantity: 2, price: 120 },
  ],
});

await app.events.publish({
  eventId: 'review-order-42',
  eventName: 'order.reviewed',
  correlationKey: 'order-42',
  payload: { approved: true },
});
```

The [complete program](examples/order-fulfillment/main.ts) simulates a payment provider that fails twice.
It also has an option for a delivery that is not possible:

```console
$ bun run main.ts
risk      ada scores 12
reserve   2 products
review    approved
charge    attempt 1, provider unavailable
charge    attempt 2, provider unavailable
charge    attempt 3, 1130 accepted
ship      res-7 leaves the warehouse
succeeded {"orderId":"order-42","receipt":"pay-31","total":1130,"tracking":"trk-90"}

$ bun run main.ts --no-courier
risk      ada scores 12
reserve   2 products
review    approved
charge    attempt 1, provider unavailable
charge    attempt 2, provider unavailable
charge    attempt 3, 1130 accepted
ship      no courier serves this address
refund    pay-31
release   res-7
compensated
```

## Stop the process and continue

With PostgreSQL, an order does not depend on the process that started it. Here the program kills itself
while the order waits for the person, and a new process picks the order up:

```console
$ bun run main.ts --crash
risk      ada scores 12
reserve   2 products
crash     the process is gone

$ bun run main.ts
review    approved
charge    attempt 1, provider unavailable
charge    attempt 2, provider unavailable
charge    attempt 3, 1130 accepted
ship      res-7 leaves the warehouse
succeeded {"orderId":"order-42","receipt":"pay-31","total":1130,"tracking":"trk-90"}
```

The second run does not reserve the stock or score the risk again, because both results were saved.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/recovery-dark.svg">
  <img src="docs/assets/recovery-light.svg" alt="The first process saves the reservation, the risk score, and the decision in PostgreSQL and then crashes. A second process continues from the saved wait, charges, ships, and finishes.">
</picture>

**A step can run more than once.** This happens, for example, when a process stops after an external call
and before its result is saved. The effect key is the same each time. Send it to the provider, as the
payment step does above, and the customer pays once.

## What you can build

| You need to | Flektor gives you |
| --- | --- |
| Run steps in parallel and join them | Edges with `all` and `any`, conditions, and weighted routes |
| Survive an unreliable service | Retries with backoff, timeouts, circuit breakers, and cached results |
| Wait for a person or another system | Events, signals, callbacks, human tasks, and timers of up to 365 days |
| Undo earlier work after a failure | Compensation steps that run when a later step fails |
| Process a list | `for_each` with a concurrency limit, batches, and bounded loops |
| Reuse and version a process | Child workflows, versions, tags, and a semantic diff between versions |
| Know what happened | A trace of every step and attempt, OpenTelemetry export, and metrics |
| Test without waiting | A test session with a manual clock and scripted replies |

**Connect to other systems.** There are connectors for [HTTP and GraphQL](docs/features/18-05-http.md),
[PostgreSQL and MySQL](docs/features/18-06-sql.md), [messaging](docs/features/18-18-messaging.md),
[S3](docs/features/18-12-s3.md), [cache](docs/features/18-01-cache.md),
[Kubernetes](docs/features/18-10-kubernetes.md), [Docker](docs/features/18-09-docker.md),
[SSH](docs/features/18-11-ssh-sftp.md), [data frames](docs/features/18-03-dataframe.md),
[decision tables](docs/features/18-04-decision-table.md), and more. HTTP and SQL are core; the others are
incubating. The [status page](docs/reference/status.md) says how each one is tested.

### Test long waits without waiting

A test runs the real engine and moves the clock by hand. This one checks that a cheap and safe order skips
the person and survives two failed payments:

```rust
let payment = Handler::sequence([
    Handler::fail("HTTP_503"),
    Handler::fail("HTTP_503"),
    Handler::output(json!({"receipt": "pay-31"})),
]);
// Register the workflow, start the order, and let two retry timers pass.
session.clock().advance_to_next_timer().await?;
session.clock().advance_to_next_timer().await?;

let result = execution.result().await?;
assert_eq!(result.node("review").unwrap().status, "skipped");
assert_eq!(result.node("charge").unwrap().attempts.len(), 3);
```

The [six tests of this example](sdk/rust/tests/order_fulfillment_example.rs) also cover the approval, the
rejection, a risky order, a payment that never succeeds, and a delivery that is not possible. TypeScript has
the same kind of session.

## Get started

| You use | Start here | Availability |
| --- | --- | --- |
| TypeScript with Bun | [Run it with Bun](docs/getting-started/typescript.md#run-it-with-bun) | Primary route. Verified with packed files on Linux x64. The registry package is pending. |
| Node.js with npm | [Run it with Node.js](docs/getting-started/typescript.md#run-it-with-nodejs) | Verified with packed files on Linux x64. The registry package is pending. |
| Rust | [Rust guide](docs/getting-started/rust.md) | Not published yet. Until 0.1.0 is on crates.io, use the [SDK source](sdk/rust/). |

To work from this checkout, follow the [local setup guide](docs/development/contributor-path.md). The
smallest program registers the [quickstart workflow](examples/quickstart/workflow.yaml), runs order 42, and
prints `{"orderId":42,"status":"processed"}`:

```typescript
import { readFile } from 'node:fs/promises';
import { Flektor, Workflow } from '@flektor-io/sdk';

const app = await Flektor.create({
  scope: { organization: 'acme', project: 'quickstart', environment: 'development' },
});
try {
  const workflow = Workflow.fromYAML(await readFile('workflow.yaml', 'utf8'));
  const result = await app.run(await app.register(workflow), { orderId: 42 });
  console.log(JSON.stringify(result.output));
} finally {
  await app.close();
}
```

The [target inventory](sdk/metadata/inventory/native-host-support.json) lists the supported platforms.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img src="docs/assets/architecture-light.svg" alt="Your application calls the SDK. The Host checks access and scope, the Runtime runs steps and retries, and Core decides what is next. Storage, your functions, and connectors sit at the edge.">
</picture>

Core decides which step is next and never touches the network or a disk, so the same history always leads
to the same decision. The Runtime runs the steps and saves each result. Read the
[architecture in ten minutes](docs/guides/architecture-in-ten-minutes.md).

| Mode | Use it for | After a restart |
| --- | --- | --- |
| **In memory** | Work inside one request, transformations, and tests | The execution is lost |
| **PostgreSQL** | Orders, approvals, and anything that takes minutes or days | Another process continues |

For networks without internet access,
[prepare the required components](docs/reference/cli.md#flektorctl-components-prepare) in advance. Use
separate Hosts for tenants that do not trust each other; see the [security policy](SECURITY.md).

### Measured speed

These results were recorded on one developer laptop. They describe a test, not a guarantee. Measure your own
workload before you size a deployment.

| Test | Result | Source |
| --- | --- | --- |
| In memory, 10 steps, 1 client | 2.4 ms per workflow at the median | [PERF-00](docs/RFC/RFC-PERF-00-stateless.md) |
| In memory, 10 steps, 128 clients | 1,642 workflows per second, 64 ms at the median | [PERF-00](docs/RFC/RFC-PERF-00-stateless.md) |
| PostgreSQL, two Hosts, 100 callers waiting | 23 ms from the last step to the caller at the median, in a development build | [PERF-19](docs/RFC/RFC-PERF-19-terminal-waits.md) |

## Learn and contribute

| Goal | Read |
| --- | --- |
| Write a workflow | [Write and test workflows](docs/guides/write-and-test-a-workflow.md), [workflow reference](docs/features/07-workflow-definition-and-composition.md) |
| Add your own operation | [Choose an extension](docs/guides/choose-an-extension.md) |
| Go to production | [Deploy and operate Flektor](docs/guides/production.md) |
| Find anything else | [Guides by task](docs/guides/index.md), [all documentation](docs/README.md), [glossary](docs/reference/glossary.md) |
| Contribute | [Contributor path](docs/development/contributor-path.md), [contributing guidelines](CONTRIBUTING.md) |

[Architecture](ARCHITECTURE.md) · [Versioning policy](docs/reference/versioning-policy.md) ·
[Release history](CHANGELOG.md) · [Release policy](RELEASE.md) · [Security policy](SECURITY.md) ·
[MIT License](LICENSE)

Open an issue for a [bug](.github/ISSUE_TEMPLATE/bug.yml), a
[feature request](.github/ISSUE_TEMPLATE/feature.yml), or a
[configuration question](.github/ISSUE_TEMPLATE/config.yml). Pull requests use
[this template](.github/PULL_REQUEST_TEMPLATE.md).
