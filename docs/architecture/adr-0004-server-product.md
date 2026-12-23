# ADR 0004: The server product starts from `flektor-server`

**Status:** Accepted for the current source in December 2026. RFC
[DEPLOY-01](../RFC/RFC-DEPLOY-01-server-product.md) asked for this decision.

**Reopened on 2026-12-23:** the owner wants a server with durable storage, authentication, and a listener
outside loopback, so that [DEPLOY-03](../RFC/RFC-DEPLOY-03-kubernetes.md) can continue. The text below describes
the current source until a new design replaces it.

## Decision

`flektor-server` is the candidate for a standalone server. Today it is a volatile, single-node server for
loopback clients, and it is not a released product. The supported way to run a durable Host is to embed
the SDK in an application, as the [production guide](../guides/production.md) describes.

`flektor-engine-host` is not a candidate. It is the process behind the SDKs, and its direct mode needs an
external port bridge that provides storage.

## The entry points

| | `flektor-server` | `flektorctl dev` | `flektor-engine-host` |
| --- | --- | --- | --- |
| Purpose | Local server | Local development with file watching | Process that an SDK starts, or an engine behind a port bridge |
| Storage | Memory | Memory | From the SDK options, or the port bridge |
| Listeners | gRPC and HTTP, loopback only | gRPC and HTTP, loopback only | Loopback for SDKs; `FLEKTOR_ENGINE_BIND` and `FLEKTOR_ADMIN_BIND` in direct mode |
| Credential | `--token-file`, `FLEKTOR_TOKEN`, or a generated token | Generated | Separate engine, control, and admin tokens |
| Authorization | One organization, workflow user role | One organization, workflow user role | From the SDK options; static service identities in direct mode |
| Shutdown | Ctrl-C or SIGTERM, then a bounded drain | Ctrl-C | SDK command, closed input, or a signal |
| Readiness | `/readyz` and `/livez` on the HTTP listener | The same | Reported to the SDK |

## What a released server needs

1. A profile that accepts a PostgreSQL connection as a secret reference, and refuses to start while
   migrations are pending. The same Host options already do this inside an application.
2. Listeners outside loopback only with a configured identity verifier, and with TLS terminated by a
   proxy. A single static token is not enough.
3. Separate credentials and a separate listener for administration.
4. A wire contract that external clients can rely on. RFC
   [SDK-14](../RFC/RFC-SDK-14-public-control-api.md) owns it.
5. An entry in the release scope, with signed archives and a clean consumer check.

The server must keep using the existing Host composition. It must not become a second engine.

## Exit codes and precedence

The server exits with `0` after a clean drain and `1` after a configuration or runtime error; argument
errors exit with `2`. A command-line option has precedence over its environment variable.
