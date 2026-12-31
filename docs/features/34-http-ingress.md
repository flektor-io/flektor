# HTTP source ingress

The HTTP ingress adapter is owned by the published `flektor-host` package. Enable it with the
opt-in `flektor-host` feature `ingress-http`; its public module is `flektor_host::ingress_http`.
The Rust SDK `server` feature enables that Host feature but does not reexport the module. The
feature is disabled by default, and constructing the adapter does not bind a listener. A caller of
`flektor-host` constructs `HttpIngressAdapter` and calls `bind`, or uses the Host option below.

The v1 profiles accept CloudEvents 1.0.2 in structured JSON and binary HTTP modes, or GitHub webhook
deliveries. Routes bind one configured Host scope and source binding. The adapter checks the peer
allowlist, authentication profile, method, declared body size, rate limit, and concurrency admission
before reading the body or constructing an ingress identity. Non-loopback listeners require a bearer
or GitHub signature profile. TLS is provided by an external terminator.

CloudEvents delivery IDs are lowercase `sha256:` digests over length-prefixed organization,
project, environment, binding ID, CloudEvent source, and CloudEvent ID values. GitHub delivery IDs
use the configured source (including an allowlisted installation ID when configured) and the
configured event identity in the same scoped, length-prefixed identity. By default, that event
identity is the lowercase SHA-256 digest of the verified request body. A durable receipt is
required before the adapter returns `202`; a duplicate returns `200`. Reuse of the same identity
with changed content returns `409`. A dropped response can be retried against the durable source
ingress ledger and workflow-start idempotency record.

Use `HttpIngressAdapter::new_with_profiles` to associate a route path with
`IngressProfile::GitHub` while keeping the existing `HttpIngressRoute` shape. GitHub requires
`Content-Type: application/json`, `X-Hub-Signature-256`, `X-GitHub-Delivery`, and
`X-GitHub-Event`. HMAC-SHA256 is computed over the unmodified request entity bytes and compared in
constant time before payload parsing or source binding lookup. Signature failures share the same
redacted 401 response. Event types are the exact keys in the configured event map; delivery IDs
must be GUIDs. A configured JSON Pointer may read an installation ID only when that ID is in the
binding's allowlist. The GitHub event name becomes the event type and all fields of the verified
JSON object are forwarded through the existing `EventEnvelope.payload` JSON map after the declared
shape has matched. Follow [GitHub's webhook validation guide](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries)
when configuring a proxy so it preserves the signed body bytes.

## Host option

The `httpIngress` Host option opens the listener for the Rust SDK (`server` feature), the
TypeScript SDK (service profile) and `flektor-server`. It needs PostgreSQL durability. The Host
reads the secrets and validates the routes while it is built, binds the listener when it starts, and
stops accepting requests first when it shuts down. Each Host applies its own rate and concurrency
limits.

```ts
const host = await Flektor.create({
  scope,
  durability,
  httpIngress: {
    listen: '127.0.0.1:8088',
    routes: [{
      path: '/events/payments',
      scope,
      bindingId: 'payments',
      principal: { subject: 'payment-provider', kind: 'service' },
      bearer: { current: {
        secret: { type: 'secret_ref', ref: 'env:PAYMENTS_TOKEN' },
        notBefore: '2027-01-01T00:00:00Z',
        notAfter: '2027-04-01T00:00:00Z',
      } },
    }],
  },
});
await host.events.registerSourceBinding({
  bindingId: 'payments',
  topic: 'payment.created',
  target: { kind: 'workflow_trigger', triggerId: 'payment-trigger' },
});
```

A route with `profile: { type: 'github', secrets, source, events }` verifies GitHub signatures.
`registerSourceBinding` is also available as `events().register_source_binding` in Rust and as
`ControlService.RegisterSourceBinding`. It requires `workflow.start` on the scope, and the binding
and an entity that it targets must be in that scope. The listener needs its own port. Outside
loopback it needs authentication on every route and external TLS termination, and in Kubernetes its
own Service and NetworkPolicy rule.

## Replay and event binding

GitHub signs only the request body. `X-GitHub-Delivery` and `X-GitHub-Event` are not authenticated
by that signature. Flektor therefore requires a per-event payload shape and, by default, derives
the event identity from the exact verified body bytes. Replaying the same body under a fresh GUID
then returns the existing receipt; changing the event header while keeping the body collides with
the same identity and returns `409 SOURCE_DIGEST_CONFLICT`.

Configure each event with one to 16 required RFC 6901 JSON Pointers. Every pointer must be at most
256 bytes, start with `/`, and resolve to a non-null value before binding lookup. A mismatch returns
`400 GITHUB_EVENT_PAYLOAD_MISMATCH` with `retryable: false`. Example pointers verified against
[GitHub's current webhook payload reference](https://docs.github.com/en/webhooks/webhook-events-and-payloads):

| Event | Suggested required pointers |
| --- | --- |
| `push` | `/ref`, `/repository` |
| `pull_request` | `/pull_request`, `/action` |
| `issues` | `/issue`, `/action` |
| `ping` | `/zen` |

Declare `GitHubIdentity::DeliveryGuid` only for an event where identical bodies can represent
distinct legitimate deliveries. This exception uses `X-GitHub-Delivery` for that event, so a fresh
GUID can replay the same body. Events to evaluate include `ping`, `workflow_dispatch`, and
`repository_dispatch`; confirm that identical bodies can be distinct deliveries in your integration
before enabling the exception. The default identity's replay protection lasts only as long as the
durable ledger retains receipts: `EventDeliveryPolicy::buffer_ttl_ms` defaults to 30 seconds. After
that window, the same body can be accepted again.

Keep the configured event set small, restrict `allowed_remote_ips`, terminate TLS, and put any
additional bearer check at the trusted proxy. Rotate the webhook secret if it may have been exposed.

The GitHub response codes are part of contract version 1 and are pinned in
[`github-contract-v1.json`](../../hosting/tests/fixtures/ingress-http/github-contract-v1.json). A new receipt returns `202`;
an identical redelivery returns `200`. Signature failure returns `401 AUTHENTICATION_FAILED`;
malformed/missing delivery returns `400 INVALID_GITHUB_DELIVERY`; missing event returns
`400 MISSING_GITHUB_EVENT`; a denied event returns `403 EVENT_NOT_ALLOWED`; invalid JSON returns
`400 INVALID_GITHUB_PAYLOAD`; an event shape mismatch returns `400 GITHUB_EVENT_PAYLOAD_MISMATCH`;
a denied installation returns `403 INSTALLATION_NOT_ALLOWED`; a
non-JSON media type or non-identity content encoding returns `415 UNSUPPORTED_MEDIA_TYPE`; and a
body over the configured cap returns `413 PAYLOAD_TOO_LARGE`. Shared route and durable-ingress
responses include `403 NETWORK_POLICY_DENIED`, `404 ENDPOINT_NOT_FOUND` or `SOURCE_NOT_FOUND`,
`405 METHOD_NOT_ALLOWED`, `409 SOURCE_DIGEST_CONFLICT`, `429 RATE_LIMITED`, `503 SOURCE_UNAVAILABLE`,
and `504 DEADLINE_EXCEEDED`. Retryable responses are `429`, `503`, and `504`. The versioned fixture
also records the common `400 INVALID_INGRESS_EVENT` and `400 INVALID_CLOUD_EVENT` mappings.

The envelope partition is the configured binding. HTTP does not provide a broker sequence; the
runtime uses the scoped event ID for durable deduplication and keeps its partition bookkeeping
bounded per binding. Each listener configuration accepts one route per scope/binding.

## Limits and lifecycle

| Setting | Default | Accepted range or maximum |
| --- | ---: | ---: |
| Request body | 1 MiB | 1 byte–10 MiB CloudEvents; 1 byte–25 MiB GitHub |
| Request deadline | 10 s | 1 ms–60 s |
| Requests per second, per binding | 100 | 1–100,000 |
| Binding concurrency | 32 | 1–4,096 |
| Global concurrency | 256 | 1–4,096 |
| Listener connections | 1,024 | 1–65,536 |
| Configured routes | required | 1–256 |
| Allowed remote IPs, per route | none | 0–256 unique addresses |
| Bearer secret handle | Host supplied | 1–256 bytes; resolved token 32–512 ASCII bytes |
| GitHub HMAC secret handle | Host supplied | 1–256 bytes; resolved key 32–512 ASCII bytes |

The consumer profile bounds each context string to 256 UTF-8 bytes, accepts at most 32 additional
attributes with names of 1–20 lowercase ASCII letters or digits, and caps their total serialized
size at 8 KiB. Binary context headers are unquoted and percent-decoded once before validation;
identity values are preserved without URI normalization. Structured JSON metadata is authoritative
when the same attributes also appear in HTTP headers. `data` and `data_base64` use the body limit
instead of the context-string limit.

Admission has no in-process waiting queue: requests beyond the global or route semaphore capacity
are rejected immediately with a retryable response. `RunningHttpIngress::shutdown` stops new
admission and waits up to the caller-provided drain grace for confirmed in-flight receipts. On grace
expiry it cancels pending work and reports `DrainExpired`.

The listener acquires a Host-owned connection budget at accept time, before TLS or request
allocation. Current connections are visible in Host status; rejected connections use the bounded
`flektor_listener_connections_rejected_total{listener="ingress"}` metric. Saturation rejects new
connections without closing established requests or receipts. The proxy remains recommended for
non-loopback ingress but is not required to provide this per-listener ceiling.

Register an `Arc<RunningHttpIngress>` with `HostBuilder::resource` to make Host quiesce and shutdown
own this lifecycle. The handle implements `ResourceLifecycle`; its asynchronous task mutex
serializes shutdown calls from shared owners without holding a synchronous lock across an await.
Dropping the last handle cancels remaining work and aborts the listener task. Resolved bearer values
are retained in `ConstantTimeToken` for the adapter lifetime; the same current or next token cannot
be reused by another configured scope/binding.

Event receipt retention belongs to the durable runtime event-delivery policy, not to the HTTP
adapter. `EventDeliveryPolicy::buffer_ttl_ms` defaults to 30 seconds and is configured through
`HostBuilder::event_delivery`; the deduplication guarantee is limited to the configured retention
window.

The bounded metrics are `flektor_http_ingress_deliveries_total{outcome}`,
`flektor_http_ingress_rejections_total{code}`, and
`flektor_http_ingress_request_duration_seconds{outcome}`. GitHub signature failures also use the
bounded `flektor_http_ingress_github_signature_rejections_total{reason}` metric, and GitHub shape
mismatches use `flektor_http_ingress_github_event_mismatch_total`. CloudEvents keeps its 1 byte–10 MiB
body range; GitHub profiles can configure up to 25 MiB with the same 1 MiB
default. Current/next rotation windows overlap for no more than 24 hours. The error and receipt JSON
bodies use contract version 1; fixtures are in `tests/fixtures/http-contract-v1.json` and
`../../hosting/tests/fixtures/ingress-http/github-contract-v1.json`.

Owner: `hosting/src/ingress_http.rs`, exported from `hosting/src/lib.rs` behind `ingress-http`.
Focused tests run with:

```sh
cargo test -p flektor-host --features ingress-http --lib ingress_http --locked
cargo test -p flektor-host --features ingress-http,security-test-support --test ingress_http_github --locked
cargo test -p flektor-host --features host,ingress-http,testing --test ingress_http_api --locked
cargo test -p flektor-app-playground --test http_ingress --locked
```
