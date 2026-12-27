# ADR 0004: The server product starts from `flektor-server`

**Status:** Accepted in December 2026 and revised on 2026-12-23, when the owner asked for a server with durable
storage, authentication, and a listener outside loopback. RFC
[DEPLOY-01](../RFC/RFC-DEPLOY-01-server-product.md) asked for this decision.

## Decision

`flektor-server` is the standalone server. It has two modes:

- **Local mode**, the default: memory only, loopback only, one token, and one organization.
- **Profile mode**, `flektor-server --config <file>`: explicit storage, callers verified by an identity
  provider, any listener address, and a separate administration listener.

Neither mode is a released product yet. Both use the existing Host composition; there is no second engine.

`flektor-engine-host` is not a candidate. It is the process behind the SDKs, and its direct mode needs an
external port bridge that provides storage.

## The entry points

| | `flektor-server` | `flektor-server --config` | `flektorctl dev` | `flektor-engine-host` |
| --- | --- | --- | --- | --- |
| Purpose | Local server | Server for clients on other computers | Local development with file watching | Process that an SDK starts, or an engine behind a port bridge |
| Storage | Memory | Memory or PostgreSQL, always explicit | Memory | From the SDK options, or the port bridge |
| Listeners | gRPC and HTTP, loopback only | gRPC and HTTP on any address; administration on loopback | gRPC and HTTP, loopback only | Loopback for SDKs; `FLEKTOR_ENGINE_BIND` and `FLEKTOR_ADMIN_BIND` in direct mode |
| Credential | `--token-file`, `FLEKTOR_TOKEN`, or a generated token | Tokens of an identity provider; a separate administration token | Generated | Separate engine, control, and admin tokens |
| Authorization | One organization, workflow user role | Grants per caller | One organization, workflow user role | From the SDK options; static service identities in direct mode |
| Shutdown | Ctrl-C or SIGTERM, then a bounded drain | The same | Ctrl-C | SDK command, closed input, or a signal |
| Readiness | `/readyz` and `/livez` on the HTTP listener | The same | The same | Reported to the SDK |

## Rules of profile mode

- **No shared token.** A caller is a subject that the identity provider signs. A static token for all callers
  cannot be revoked for one of them.
- **Nothing implicit.** The file must name the storage. The server never creates or migrates a schema; it
  stops when migrations are pending.
- **Checks before listening.** Identity keys and storage are checked first. A failure opens no listener.
- **TLS outside.** The listeners do not terminate TLS. A proxy or mesh must, before traffic crosses a network.
- **Administration stays local.** Its listener accepts only a loopback address and only its own token.
- **Engine operations stay closed.** A verified caller can use the control and workflow APIs. Every other
  engine operation needs an internal token that the server never shows, so remote workers cannot attach.

[Feature 21](../features/21-configuration-and-deployment.md#server-profile) describes the file.

## What a released server still needs

1. Support for remote workers, or a decision to leave them out.
2. An entry in the release scope, with signed archives and a clean consumer check.
3. The stable version of the [public workflow API](adr-0005-public-workflow-api.md).

## Exit codes and precedence

The server exits with `0` after a clean drain and `1` after a configuration or runtime error; argument
errors exit with `2`. In local mode, a command-line option has precedence over its environment variable.
`--config` cannot be combined with the options of local mode.
