# Flektor Console

This application is internal and outside the 0.1.0 release. Its implementation remains in the
repository for a possible additive 1.x release.

`flektor-console` is an optional, separately built application. It is not part of `flektor-sdk`,
does not compose a Host, and does not connect to storage, queue, identity, or deployment adapters.
The Axum process serves the checked-in Vite output and forwards an explicit allow-list of
authenticated Host Connect-JSON ControlService methods. Worker and deployment operations use the
optional public Host Admin gRPC endpoint.

## Build and install

Build the browser assets from their locked source, then build or install the Rust binary:

```sh
cd apps/console/web
bun install --frozen-lockfile
bun run typecheck
bun run build
bun run check:reproducible
bun run test
bun run check:a11y
bun run check:supply-chain
cd ../../..
cargo build --release -p flektor-console --locked
```

For a source installation from a reviewed Flektor tag, use
`cargo install --path apps/console --locked`. To update, build the reviewed tag's browser assets and
replace the installed binary with `cargo install --path apps/console --locked --force`. The
application version follows the workspace version. Keep the matching `flektor-console.cdx.json` and
`THIRD-PARTY-NOTICES.txt` with the installed binary. Regenerate the embedded browser output only by
running `bun run build` in `apps/console/web`; do not edit `web/dist` by hand.

## Runtime configuration

Set `FLEKTOR_CONSOLE_HOST_ENDPOINT` to the Host Connect-JSON origin (scheme, host, and port only),
then run `flektor-console`. The listener defaults to `127.0.0.1:7070`; override it with
`FLEKTOR_CONSOLE_LISTEN`. A loopback setup relies on the local trust boundary. For any non-loopback
listener, put the Console behind an external proxy that enforces operator authentication on every
UI/API route and terminates TLS, and set both `FLEKTOR_CONSOLE_AUTHENTICATED=true` and
`FLEKTOR_CONSOLE_TLS_TERMINATED=true`. These flags declare the external boundary; Console cannot
verify the proxy configuration. Do not expose the listener directly to an untrusted network.

The operator enters the Host bearer and scope in the page. The browser holds the bearer in page
memory only, and the Rust proxy forwards it on each Host call without logging or retaining it. The
Host remains the authority for scope, identity, authorization, redaction, and durable state. The
proxy rejects missing credentials, caps request and response bodies, does not follow upstream
redirects, and forwards no method outside its allow-list. Configure
`FLEKTOR_CONSOLE_ADMIN_ENDPOINT` to enable workers and deployments; the UI accepts a separate Host
Admin bearer and product scope.

The v1 UI supports execution visibility, detail, timeline, pending queue status, pause, resume, retry
from a named node on failed executions, terminate confirmation, and receipt lookup after an uncertain
response. The Schedules view lists explicit Host pages, shows schedule detail, and supports
revision-guarded pause, resume, and trigger actions. It shows command scope, command ID, expected and
observed revisions, and the returned receipt; a principal is shown when the Host returns it, with an
explicit unavailable label otherwise. An uncertain schedule mutation can be recovered by exact
schedule and command ID without resubmitting it. When Host Admin is configured, Workers & deployments
shows Host workers and product-scoped builds, confirms revision-guarded state or rollout changes,
and recovers the durable receipt by command ID. Visibility pages show `indexedThrough` and lag
warnings, and all pages advance only on an explicit operator action. Before opening a session, the UI
negotiates its bundled contract version and digest with the Host `Negotiate` API. Pin the Console to a
Host release that supports the negotiated ControlService and Host Admin contracts.

`GET /healthz` reports the Console version. `GET /readyz` is ready only when the configured Host's
readiness endpoint responds successfully. Both return bounded data and use `Cache-Control: no-store`.

## Supply chain and checks

`web/bun.lock` pins the browser toolchain. `web/dist/`, `flektor-console.cdx.json`, and
`THIRD-PARTY-NOTICES.txt` are generated artifacts. Run the commands above to regenerate and verify
them. The SBOM covers the Cargo runtime dependency graph and the bundled JavaScript runtime
dependencies; build-only browser tools stay in the lockfile and dependency checks. The notice file
contains the Console package's Rust notices for the selected target plus license text for each
bundled browser runtime dependency. The supply-chain check also applies the license policy to all
locally installed browser packages, including development tools.

Focused Rust checks are `./scripts/check.sh fast flektor-console` and
`cargo test -p flektor-console --locked`. The repository-wide stable suite remains required before
closing an RFC that changes this artifact.
