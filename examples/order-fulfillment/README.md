# Order fulfillment example

An online shop takes an order. Every step feeds a later one:

1. **Price** adds up the items.
2. **Reserve stock** and **score risk** run at the same time.
3. **Decide** sends an order to a person when it costs 1,000 or more, or when its risk is 70 or more.
4. **Charge** retries when the payment provider is down.
5. **Ship** creates the shipment, and the order finishes with its receipt and tracking number.

If the person rejects the order, the payment never succeeds, or no courier can ship it, Flektor refunds the
payment and releases the stock, as far as each one happened.

| File | Content |
| --- | --- |
| [`workflow.yaml`](workflow.yaml) | The steps, the conditions, the retries, and the compensation |
| [`main.ts`](main.ts) | A TypeScript application that supplies the steps and sends the decision |
| [`order_fulfillment_example.rs`](../../sdk/rust/tests/order_fulfillment_example.rs) | Six tests with a manual clock |

## Run it in memory

The npm packages are not published yet. Prepare the SDK as described in the
[local setup guide](../../docs/development/contributor-path.md). In a directory that can resolve
`@flektor-io/sdk`, with a copy of both files, run:

```sh
bun run main.ts
bun run main.ts --reject
bun run main.ts --no-courier
```

The order costs 1,130, so it waits for a person. The second command rejects it. The third one approves it,
but the shipment fails after the payment.

## Run it with PostgreSQL

Flektor verifies the TLS certificate of the database. A local database needs a certificate too, and
`sslrootcert` in the connection string names its authority. Set `FLEKTOR_DATABASE_URL`, create the schema
once, stop the first run with `--crash`, and run the program again:

```sh
flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL --schema flektor
bun run main.ts --crash
bun run main.ts
```

The second run continues the same order and finishes it without a new reservation. The order ID is the
idempotency key, so a run after the order ends reports `EXECUTION_CONFLICT`. Change the ID to start
another order.

## Test it

```sh
cargo test -p flektor-sdk --all-features --test order_fulfillment_example
```

The tests replace the steps of the application with scripted replies.

## Good to know

The steps use the `APP.` prefix that the managed TypeScript Host reserves for functions of the application.
The `local` organization accepts them directly. Another organization needs them in its operator allow-set.
