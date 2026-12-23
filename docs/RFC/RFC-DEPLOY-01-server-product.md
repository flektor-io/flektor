# RFC DEPLOY-01 · Define an independently deployable Flektor server

**Partially implemented · P1 · CLI, loopback application and Host**

## Context and problem

Flektor can run inside an application or behind a listener. The repository already has
[a local single-node flektor-server](../../apps/cli/src/bin/flektor-server.rs) using
LocalHostProcess and a distinct [engine Host binary](../../apps/loopback/src/bin/flektor-engine-host.rs).
The [loopback package](../../apps/loopback/README.md) also owns a private SDK bridge.
The local CLI server prints the session token on startup. A production service must
exclude secrets from startup output. A local binary alone does not establish a released
server product.

## Starting point and prerequisites

**First task** — Compare existing server entry points.

- Use the decision on engine versus management responsibilities from [PLATFORM-01](RFC-PLATFORM-01-engine-platform-boundary.md).
- Use the tested mode and recovery matrix from [DEPLOY-04](RFC-DEPLOY-04-execution-matrix.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Inventory startup inputs, transport endpoints, process lifetime, authentication,
   secret sources, shutdown signals and storage selection for each entry point.
   Decide which existing composition can support a standalone service. Keep the local
   developer command and SDK bridge lifecycle stable. Avoid another engine.
2. Define an explicit server profile with validated configuration, configurable binds,
   scoped authorization, bounded requests and streams, health, readiness and graceful
   drain. Require authentication off loopback and documented external TLS termination.
   Use secret references. Reject ambiguous or unsupported profiles before accepting work.
3. Support a small volatile smoke deployment first. Add durable readiness only after
   explicit migration and activation authority checks. Follow the [production guide](../guides/production.md).
   Keep administration independently authorized and internal endpoints private.
4. Document the binary identity, exit codes, configuration precedence and release
   inventory requirements. Coordinate any public wire change with SDK-14.

## Acceptance criteria

Start the actual candidate binary in a subprocess. Test invalid configuration,
missing credentials, non-loopback rejection, readiness transitions, one authenticated
order, cancellation, SIGTERM, bounded drain and restart. Scan captured output for
fixture secrets. Check existing local and embedded sessions still close correctly.

## Scope and rollback

Keep standalone distribution opt-in until packaged tests pass. Roll back to the prior
entry point without changing stored data. No silent database creation, token logging
in the service profile or renaming the private ABI.

## Verification and handoff

For Rust edits run `bash ./scripts/check.sh fast <package>` and focused owner tests
with a positive test count. Select packages from manifests. Check affected consumers
and run API, contract and generated checks when those boundaries change.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record (December 2026)

[ADR 0004](../architecture/adr-0004-server-product.md) compares the entry points, selects
`flektor-server` as the candidate, and lists what a released server needs. It stays a volatile server on
loopback.

The review found that the binary could not run any workflow: it granted no organization to its token, so
the Host denied every registration and start. These changes make it usable:

- `--organization` and `FLEKTOR_ORGANIZATION` select the organization. The default is `local`.
- `--token-file` reads the token from a file. A configured token is never printed. Only a generated token
  is printed, once.
- `/livez` and `/readyz` are served on the HTTP listener.
- On Unix, SIGTERM drains the server in the same way as Ctrl-C.

| Criterion | Evidence in `apps/cli/tests/server_process.rs` |
| --- | --- |
| One authenticated order; no secret in the output; readiness | `a_configured_server_runs_an_order_without_printing_its_token` |
| Missing or wrong credentials | `another_token_or_organization_is_rejected` |
| Generated token | `a_generated_token_is_printed_once` |
| Invalid configuration and non-loopback listeners | `an_invalid_configuration_stops_before_listening` |
| SIGTERM | `a_termination_signal_drains_the_server` (Unix only) |

The tests start the real binary. Results: 4 passed on Windows and 5 passed on Linux. Not covered: readiness while draining, a drain with work in progress,
cancellation through this binary, and restart. The server waits 10 seconds for its helper process, longer
than the 5-second drain limit of the helper. It does not notice when the helper ends by itself.

Pending: a durable profile and listeners outside loopback. They need the public contract of SDK-14.
