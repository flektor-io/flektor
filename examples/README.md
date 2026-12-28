# Examples

Each example is a small program in Rust and TypeScript that you can read from top to bottom.

| Example | What it teaches |
| --- | --- |
| [Quickstart](quickstart/rust/README.md) ([TypeScript](quickstart/typescript/README.md)) | Run your first workflow |
| [Order fulfillment](order-fulfillment/README.md) | Parallel steps, retries, and compensation |
| [Expense approval](expense-approval/README.md) | Wait for a person, and query and update a running execution |
| [User signup](user-signup/README.md) | Wait for an event with a time limit |
| [Daily report](daily-report/README.md) | Run a workflow on a schedule |
| Your own operation ([Rust](connectors/minimal-rust/README.md), [TypeScript](connectors/minimal-typescript/README.md)) | Add an operation that a workflow can call |

To deploy a durable Host or application, see [Server](deployment/server/README.md) or
[TypeScript service](deployment/typescript-service/README.md).

## How an example is organized

| File | Content |
| --- | --- |
| `workflow.yaml` | The steps and the order between them. Both languages read the same file. |
| `domain` | The data that goes into and out of each step |
| `operations` | What each step does |
| `main` | Register the workflow, start it, and print the outcome |

## Run from a checkout

Rust examples use the SDK of the checkout. Run `cargo run` in the `rust` directory of the example.
The quickstart and "Your own operation" are different: they show how an external project depends on
the published packages. Their READMEs explain how to run them from a checkout.

For TypeScript, [build the SDK](order-fulfillment/README.md#run-it-in-memory), then copy the example
into the SDK workspace so that Bun finds the build. From `sdk/typescript`:

```bash
mkdir -p .generated && cp -r ../../examples/user-signup .generated/
cd .generated/user-signup/typescript && bun run src/main.ts
```

## Examples that need PostgreSQL

Expense approval and the daily report keep state between messages or runs.
[Start the local database](postgres/README.md) first.

SDK examples use public interfaces. Cross-layer engine scenarios live in
[`apps/playground`](../apps/playground/).

## Owns

Runnable examples for the published Rust and TypeScript SDKs.

## Depends on

The public SDK entry points and the versioned contract examples they consume.

## Does not own

Engine test scenarios or private implementation APIs. Cross-layer engine scenarios belong in
`apps/playground`.
