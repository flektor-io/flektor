# Examples

## Owns

Runnable examples for the published Rust and TypeScript SDKs.

## Depends on

The public SDK entry points and the versioned contract examples they consume.

## Does not own

Engine test scenarios or private implementation APIs. Cross-layer engine scenarios belong in
`apps/playground`.

This directory contains runnable examples for the published Rust and TypeScript SDKs. Start with the
[getting-started guides](../docs/getting-started/README.md), then read the
[order fulfillment example](order-fulfillment/README.md) and use [message examples](messages/README.md)
for equivalent Rust and TypeScript payloads, [quickstarts](quickstart/) for release
verification, and the [TypeScript service container](deployment/typescript-service/README.md) for
offline runtime staging and Kubernetes deployment.

Cross-layer engine scenarios live in `apps/playground`; SDK examples should use only published SDK
entry points.
