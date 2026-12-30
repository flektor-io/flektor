# RFC 0006: HTTP event ingress

- **Status:** Draft
- **Target:** 0.2.0
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Summary

Let a Host open a listener that receives CloudEvents and GitHub webhooks, and turns them into durable
events that wake waiting executions or start workflows.

## Current state

`hosting/src/ingress_http.rs` implements `HttpIngressAdapter` with `CloudEvents` and `GitHub`
profiles, bearer rotation, limits, and peer allowlists. `flektor-sdk` enables it with the `server`
feature. The engine host and `flektor-server` do not. See
[HTTP ingress](../features/34-http-ingress.md). The Host already composes a durable source-binding
registry and a reference event source when it has storage and event ingress.

## Configuration

```ts
httpIngress: {
  listen: '0.0.0.0:8088',
  globalConcurrency: 256,
  maxConnections: 1024,
  routes: [{
    path: '/events/payments',
    scope: { organization: 'acme', project: 'payments', environment: 'production' },
    bindingId: 'payments',
    principal: { subject: 'payment-provider', kind: 'service' },
    profile: { type: 'cloudEvents' },
    bearer: { current: {
      secret: secretRef('vault:ingress/payments#token'),
      notBefore: '2027-01-01T00:00:00Z',
      notAfter: '2027-04-01T00:00:00Z',
    } },
    limits: { maxBodyBytes: 1048576, requestDeadlineMs: 10000, requestsPerSecond: 100, maxConcurrency: 32 },
    allowedRemoteIps: [],
  }],
}
```

The `github` profile adds `secrets`, `source`, `installation`, and `events`, mirroring
`GitHubProfile`.

## Source bindings from the SDKs

A route points to a source binding. Rust can register one through the Host product API. The
TypeScript SDK has no operation for it. Add `registerSourceBinding` to the control protocol and to
both SDKs, authorized per scope. Without this, TypeScript users cannot use the listener.

## Composition

The Host builds `HttpIngressAdapter::new_with_profiles` with its event source, binding registry, and
resolver, calls `with_host_readiness_handle`, and binds after all storage is ready. Shutdown stops
accepting first.

## Security

A non-loopback listener requires bearer or signature authentication on every route and external TLS
termination. The listener never shares a port with control, engine, or admin listeners. In
`flektor-server` it needs its own Service and NetworkPolicy rule.

## Guarantees

`202` is returned only after the durable receipt. A duplicate returns `200`. The same identity with
different content is a conflict. Several Hosts can serve the same routes behind a load balancer;
the rate and concurrency limits are per Host.

## Testing

The existing adapter tests, plus TypeScript end to end that registers a binding, posts an event, and
observes the workflow start and resume; duplicate and conflict; secret rotation; limits; a GitHub
signature; and restart between receipt and dispatch.
