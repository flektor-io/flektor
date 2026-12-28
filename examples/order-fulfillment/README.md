# Order fulfillment walkthrough

The shop receives an order and returns a receipt and tracking number. Inventory, payment, and
shipping are simulated locally. Use [workflow.yaml](workflow.yaml) for the graph,
the [TypeScript](typescript/src/main.ts) or [Rust](rust/src/main.rs) application, and the [Rust scenarios](../../sdk/rust/tests/order_fulfillment_example.rs)
for assertions against the same graph.

## Read the workflow

| Stage | What to look for |
| --- | --- |
| Price the order | `price` uses quantities and unit prices from the event. Later steps read its output through `@node.price.output.total`. |
| Reserve and assess | `all` starts stock reservation and risk scoring in parallel, then joins both before `decide`. |
| Wait for a decision | A total of at least 1,000 or a risk score of at least 70 routes to `review`. The `order.reviewed` event resumes the wait by order ID. A rejection fails the approval assertion. |
| Charge and ship | Payment retries temporary failures with backoff, up to four attempts. Shipping receives the reservation produced by the stock handler. |
| Compensate | A shipping failure after a successful charge triggers a refund and releases stock. A rejection or exhausted payment retries releases stock. |

The application registers the YAML and provides handlers for the `APP.*` operations. It calls
`start` to get an execution handle before the approval arrives, publishes the review event, and
then waits for the terminal result. In a service, the review can come from a separate request.

## Run the scenarios from a checkout

Use the [development toolchain](../../docs/development/README.md), including the pinned Rust
toolchain and `protoc`. From the repository root:

```sh
cargo test --locked -p flektor-sdk --features testing --test order_fulfillment_example
```

Expect six passing tests. Start with the cheap, low-risk order to see the approval branch skipped
and payment succeed on the third attempt. The tests advance the engine's manual clock to reach
retry timers and record the effects delivered to each mocked handler. No database is required.

## Run it in memory

The same shop in Rust needs no setup beyond the toolchain. From `rust`, run `cargo run`,
`cargo run -- --reject`, or `cargo run -- --no-courier`.

For TypeScript, use Bun and a [supported native target](../../sdk/metadata/inventory/native-host-support.json).
The [Dev Container](../../docs/development/README.md) provides the Rust and Wasm build tools for
the checkout path.

**From a checkout**, build the SDK and its local Host together. Run this from the repository root
in a Bash-compatible shell:

```sh
export FLEKTOR_NATIVE_RUNTIME_ASSET_DIR="$PWD/target/sdk-host-assets"
cd sdk/typescript
bun install --frozen-lockfile
bun run generate:wasm
bun run generate:wasm-kernel
bun run build

mkdir -p .generated
cp -r ../../examples/order-fulfillment .generated/
cd .generated/order-fulfillment/typescript
```

Copying into the SDK workspace lets Bun resolve the locally built `@flektor-io/sdk`. Use matching
SDK and Host builds if startup reports a contract mismatch.

**From npm**, when [release availability](../../docs/reference/release-availability.md) shows that
the SDK and your target runtime are published, copy this directory and run `bun add @flektor-io/sdk`
in `typescript`.

From the `typescript` directory, with `FLEKTOR_DATABASE_URL` unset, run:

```sh
bun run src/main.ts
bun run src/main.ts --reject
bun run src/main.ts --no-courier
```

| Command | Expected behavior |
| --- | --- |
| Default | The 1,130 order waits for approval. Payment succeeds on attempt three, then shipping returns a tracking number. The final status is `succeeded`. |
| `--reject` | Stock is released without a charge. The final status is `compensated`. |
| `--no-courier` | Shipping fails after the charge. The refund and stock release run, and the final status is `compensated`. |

## Run it with PostgreSQL

Use a fresh demo database and a shell that supports `SIGKILL`. Follow the
[PostgreSQL deployment checklist](../../docs/guides/production.md#postgresql-durable-deployment-checklist)
for TLS and migrations. Set `FLEKTOR_DATABASE_URL` to the TLS connection string and migrate schema
`flektor` once. From the repository root, you can run the CLI directly from source:

```sh
cargo run --locked -p flektor-app-cli --bin flektorctl -- \
  storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL --schema flektor
```

Return to the `typescript` directory and run these commands in the same shell:

```sh
bun run src/main.ts --crash
bun run src/main.ts
```

The first process exits abruptly during the review wait. The second starts with the same request
and execution idempotency key, publishes the approval, and completes the order. Look for
`succeeded` without a second `reserve` or `risk` entry. Use a fresh demo database or change the
order, request, and event IDs together to repeat the experiment after it completes.

An execution idempotency key identifies the order. For an external effect such as a real
payment, pass the handler's `context.effectKey` to the provider. See
[retries and external effects](../../docs/features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects)
for the failure window after an external call succeeds and before its result is saved.
