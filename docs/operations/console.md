# Flektor Console operations

Flektor Console is retained as an internal application binary and is outside the 0.1.0 release. This
operating guide describes repository-only use; the product does not publish or announce Console in
1.0.
It serves embedded static assets and acts as a small, authenticated proxy to a configured Host
Connect-JSON origin. It does not read Host tables, construct infrastructure adapters, or implement
workflow state transitions.

## Install and update

Build from a reviewed repository tag so the Rust binary and embedded web assets use the same source
version:

```sh
cd apps/console/web
bun install --frozen-lockfile
bun run build
cd ../../..
cargo install --path apps/console --locked
```

For an update, repeat the build at the selected tag and run
`cargo install --path apps/console --locked --force`. Keep the binary, its matching
`apps/console/flektor-console.cdx.json`, and `apps/console/THIRD-PARTY-NOTICES.txt` together in the
release package. This source-install workflow does not imply that Flektor publishes a Console
release through the SDK package channels.

## Configure the proxy boundary

At minimum, configure the Host origin and run the default loopback listener:

```sh
export FLEKTOR_CONSOLE_HOST_ENDPOINT='https://host.example'
export FLEKTOR_CONSOLE_LISTEN='127.0.0.1:7070'
# Optional: public Host Admin gRPC endpoint for worker/deployment operations.
export FLEKTOR_CONSOLE_ADMIN_ENDPOINT='http://127.0.0.1:50052'
flektor-console
```

The Control endpoint must be an HTTP or HTTPS origin without a path, credentials, query, or fragment.
The optional Admin endpoint must use the same origin form. Remote Admin endpoints require HTTPS;
loopback endpoints may use HTTP. The Console uses the public Host Admin service and does not build a
Host Admin adapter or connect to storage directly.
For a non-loopback listener, use a trusted reverse proxy that authenticates every Console route,
preserves the operator bearer sent to the Host, terminates TLS, and restricts the upstream listener
to the proxy. Then declare that boundary with:

```sh
export FLEKTOR_CONSOLE_LISTEN='0.0.0.0:7070'
export FLEKTOR_CONSOLE_AUTHENTICATED=true
export FLEKTOR_CONSOLE_TLS_TERMINATED=true
```

The process checks that both declarations are present before binding a non-loopback address. They
are configuration assertions, not an in-process TLS or identity implementation. Keep readiness
probes on the trusted side of the proxy or explicitly allow only the fixed `/healthz` and `/readyz`
responses.

The operator enters a Control bearer, namespace, and environment in the UI. When the Admin endpoint
is configured, the UI also accepts a separate Host Admin bearer and product scope. Each credential
remains in page memory and is sent to the Console with its corresponding request; the proxy forwards
the Control bearer to Connect-JSON and the Admin bearer as gRPC authorization metadata. Neither
credential is persisted or logged. The Host decides identity, permissions, cross-scope access, and
redaction. The Console does not persist pages, export records, or automatically retry a mutation.

## Supported Host operations

On connection, the UI negotiates the Console contract bundle digest with the Host `Negotiate` API
before loading `GetInfo` and execution pages. A failed or incompatible negotiation stops the
connection. The UI shows execution detail, the redacted timeline, pending queue status, and Host
control receipts. Visibility cursors are advanced only when the operator selects a page;
`indexedThrough` and lag above five seconds are shown when returned. Pause and resume use the
displayed execution revision. Failed executions can be retried from a named node through the Host's
`RerunFrom` control action. Terminate requires an explicit confirmation. If a mutation times out,
the UI retains the generated command ID in memory and offers receipt lookup before another action.

The Schedules view lists Host pages and shows the selected schedule's observed revision and next/last
occurrence. Pause, resume, and manual trigger send the selected revision with a fresh command ID; the
UI displays scope, command ID, principal when the receipt provides it, expected and observed
revisions, and the exact write/occurrence receipt. If a mutation times out, Console queries the
durable receipt by schedule and command ID before allowing another action. It never resubmits the
mutation automatically.

When Host Admin is configured, Workers & deployments lists Host workers and product-scoped builds.
Build-state and rollout-policy changes show the selected product scope, observed revision, and
command ID in a confirmation dialog. The Host applies authorization and revision checks. Console
shows the returned Admin receipt and can recover it by command ID after an uncertain response.
Workers and deployment pages advance only when the operator selects a page.

At narrow viewport widths, focus the named execution or schedule results region and use the left and
right arrow keys to inspect every table column without widening the page.

The Control proxy forwards only the following Connect-JSON methods:
`GetHostStatus`, `GetExecution`, `QueryExecutions`, `ListTimeline`, `GetExecutionTrace`,
`SubmitControl`, `GetControlReceipt`, `GetInfo`, `ListSchedules`, `GetSchedule`, `PauseSchedule`,
`ResumeSchedule`, `TriggerSchedule`, `GetScheduleReceipt`, and `GetPendingExecutionStatus`, plus
EngineService `Negotiate`. Worker and deployment operations use the separate public HostAdminService
gRPC endpoint. This Console adds no protobuf or persisted-state fields; it uses APIs already exposed
by the Host. Keep the Console and Host contract bundle compatible; negotiation checks the bundled
version and digest at connection time.

## Health and supply chain

`GET /healthz` returns the Console version. `GET /readyz` checks the configured Host readiness
endpoint and returns unavailable when the Host cannot report readiness. Responses contain only a
fixed status and version, have no-store caching, and do not require a Host bearer.

The web build is checked for reproducibility by hashing two consecutive Vite builds. The checked-in
CycloneDX file is generated from Cargo metadata and the Bun lock's production dependency graph;
third-party notices include Rust dependencies for the Console package and selected target, plus
browser runtime license text. The license check also covers locally installed browser development
tools; platform-specific optional packages absent from the local installation are outside that
local check. Regenerate or verify the artifacts after changing either manifest or lockfile:

```sh
cd apps/console/web
bun install --frozen-lockfile
bun run check:reproducible
bun run check:supply-chain
```

No remote scripts, stylesheets, fonts, telemetry, or other external assets are requested by the UI.
