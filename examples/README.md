# Examples

Start with [order fulfillment](order-fulfillment/README.md). It uses one workflow to demonstrate
parallel work, approval by event, payment retries, compensation, and crash recovery.

| Goal | Example |
| --- | --- |
| Check a standalone SDK installation | [Rust](quickstart/rust/README.md) or [TypeScript](quickstart/typescript/README.md) consumer project |
| Compare Rust and TypeScript payloads | [Message examples](messages/README.md) |
| Write a connector | [Rust connector project](connectors/minimal-rust/README.md) |
| Deploy a durable Host or application | [Server](deployment/server/README.md) or [TypeScript service](deployment/typescript-service/README.md) |

SDK examples use public interfaces. Cross-layer engine scenarios live in
[`apps/playground`](../apps/playground/).

## Owns

Runnable examples for the published Rust and TypeScript SDKs.

## Depends on

The public SDK entry points and the versioned contract examples they consume.

## Does not own

Engine test scenarios or private implementation APIs. Cross-layer engine scenarios belong in
`apps/playground`.
