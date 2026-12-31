# Connectors

Connectors add workflow operators through the neutral plugin API. Each connector owns its
descriptor, schemas, typed configuration, limits, and error mapping. A connector package may
provide deterministic in-process behavior or delegate external I/O through a Host capability.

The engine and connector contracts do not depend on concrete provider implementations. External
clients, credentials, egress policy, health checks, and readiness belong to the Host provider in
`connectors/<id>/provider`. Connectors do not depend on Core implementation crates or on each other.

## Inventory

This table is generated from the versioned connector catalog and status contract. The detailed
guide for each connector describes its operations, configuration, limits, provider behavior, and
evidence.

Provider test evidence is classified separately from operational status. `real-service-ci` means
the promotion suite runs against a service such as PostgreSQL, Redis, Kafka, Docker, or a Kind
cluster in CI. `local-fake` means tests use a local fixture server, process, or filesystem; it does
not validate an external provider. `mock-only` means the provider boundary is exercised with
in-process fakes or mocks. `none` means no provider test evidence is recorded.

<!-- BEGIN GENERATED CONNECTOR STATUS -->
| Package | Ring | Status | Provider test evidence | Reference |
| --- | --- | --- | --- | --- |
| `flektor-cache` | incubating | operational | real-service-ci | [18-01-cache.md](18-01-cache.md) |
| `flektor-data-plane` | incubating | operational | real-service-ci | [18-14-data-plane.md](18-14-data-plane.md) |
| `flektor-data-validation` | incubating | operational | mock-only | [18-02-data-validation.md](18-02-data-validation.md) |
| `flektor-dataframe` | incubating | operational | mock-only | [18-03-dataframe.md](18-03-dataframe.md) |
| `flektor-decision-table` | incubating | operational | mock-only | [18-04-decision-table.md](18-04-decision-table.md) |
| `flektor-docker` | incubating | operational | real-service-ci | [18-09-docker.md](18-09-docker.md) |
| `flektor-http` | core | operational | local-fake | [18-05-http.md](18-05-http.md) |
| `flektor-kubernetes` | incubating | operational | local-fake, real-service-ci | [18-10-kubernetes.md](18-10-kubernetes.md) |
| `flektor-messaging` | incubating | operational | real-service-ci | [18-18-messaging.md](18-18-messaging.md) |
| `flektor-python` | incubating | operational | mock-only | [18-07-python.md](18-07-python.md) |
| `flektor-reconcile` | incubating | operational | mock-only | [18-15-reconcile.md](18-15-reconcile.md) |
| `flektor-s3` | incubating | operational | local-fake | [18-12-s3.md](18-12-s3.md) |
| `flektor-shell` | incubating | operational | local-fake | [18-08-shell.md](18-08-shell.md) |
| `flektor-sql` | core | operational | real-service-ci | [18-06-sql.md](18-06-sql.md) |
| `flektor-ssh` | incubating | operational | local-fake | [18-11-ssh-sftp.md](18-11-ssh-sftp.md) |
<!-- END GENERATED CONNECTOR STATUS -->

The HTTP provider restricts pagination to the initial request's origin; see its
[guide](18-05-http.md) for pagination and redirect behavior.

Capability descriptors also classify external waits with the optional `awaitsExternal` field in the
versioned capability catalog. The Host releases the executor slot for declared waits from HTTP,
cache, SQL, messaging, S3, business-audit, and artifact capabilities. The plugin API defaults the
field to `false`, and remote providers that omit it keep the existing slot-holding behavior.

## Effects by operation

The effect class comes from each operator descriptor in the first-party catalog. A key placement
describes the provider boundary; `not declared` means the provider does not publish a bounded
deduplication window.

<!-- BEGIN GENERATED CONNECTOR EFFECTS -->
| Operation | Configuration | Effect class | Key placement | Dedup window |
| --- | --- | --- | --- | --- |
| `FLEKTOR.CACHE:OPERATION` | operation=CACHE | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.CACHE:OPERATION` | operation=cache | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.CACHE:OPERATION` | operation=cache_aside | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.CACHE:OPERATION` | operation=compare_and_set | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=decrement | `idempotent_by_key` | effectKey | 30 days |
| `FLEKTOR.CACHE:OPERATION` | operation=delete | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=exists | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=get | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=get_counter | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=get_or_set | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.CACHE:OPERATION` | operation=increment | `idempotent_by_key` | effectKey | 30 days |
| `FLEKTOR.CACHE:OPERATION` | operation=invalidate_namespace | `idempotent_by_key` | effectKey | 30 days |
| `FLEKTOR.CACHE:OPERATION` | operation=mdelete | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=mget | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=mset | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=set | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=set_if_absent | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=touch | `idempotent` | — | — |
| `FLEKTOR.CACHE:OPERATION` | operation=ttl | `idempotent` | — | — |
| `FLEKTOR.DATA_PLANE:QUALITY` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.DATA_PLANE:LOAD` | — | `idempotent_by_key` | durable load ledger batch identity | load ledger retention |
| `FLEKTOR.DATA_PLANE:CDC_WINDOW` | — | `idempotent` | durable CDC window identity | — |
| `FLEKTOR.DATA:VALIDATE` | — | `pure` | — | — |
| `FLEKTOR.DATA:FRAME` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.ASSET:DECISION_TABLE` | — | `pure` | — | — |
| `FLEKTOR.DOCKER:RUN` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.HTTP:REQUEST` | effectMode=at_least_once | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.HTTP:REQUEST` | effectMode=idempotent_by_key | `idempotent_by_key` | Configured outbound HTTP header | not declared |
| `FLEKTOR.HTTP:GRAPHQL` | effectMode=at_least_once | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.HTTP:GRAPHQL` | effectMode=idempotent_by_key | `idempotent_by_key` | GraphQL capability effect_key field | not declared |
| `FLEKTOR.KUBERNETES:RUN` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.MESSAGING:PUBLISH` | — | `at_least_once` | Provider effect-key header or attribute and message key | — |
| `FLEKTOR.MESSAGING:PUBLISH_BATCH` | — | `at_least_once` | Per-message provider effect-key header or attribute and message key | — |
| `FLEKTOR.MESSAGING:CONSUME_WINDOW` | — | `idempotent` | Kafka offset and lease identity | — |
| `FLEKTOR.MESSAGING:ACK` | — | `idempotent` | Kafka receipt identity | — |
| `FLEKTOR.PYTHON:RUN` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.RECONCILE:COMPARE` | — | `pure` | — | — |
| `FLEKTOR.S3:GET` | — | `idempotent` | — | — |
| `FLEKTOR.S3:PUT` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.SHELL:RUN` | — | `at_least_once` | FLEKTOR_EFFECT_KEY environment variable | — |
| `FLEKTOR.SQL:QUERY` | — | `idempotent` | — | — |
| `FLEKTOR.SQL:EXECUTE` | idempotencyMode=ledger | `idempotent_by_key` | flektor_sql_effects.effect_key | ledger row retention |
| `FLEKTOR.SQL:EXECUTE` | idempotencyMode=unsafe | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.SQL:BATCH` | idempotencyMode=ledger | `idempotent_by_key` | flektor_sql_effects.effect_key | ledger row retention |
| `FLEKTOR.SQL:BATCH` | idempotencyMode=unsafe | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.SSH:RUN` | — | `at_least_once` | Host capability invocation context | — |
| `FLEKTOR.SSH:SFTP` | — | `at_least_once` | Host capability invocation context | — |
<!-- END GENERATED CONNECTOR EFFECTS -->

## Status and activation

The [connector status contract](../../contracts/1.0.0/connector-status.json) records the verified
status of each package. `operational` means that the package has implementation and evidence for
its declared operations. `capability-forwarding` means the connector validates input and delegates
the operation to a Host capability. These statuses do not select a provider in a default SDK
profile.

The [first-party catalog](../../contracts/1.0.0/first-party-connector-catalog.json) defines the
1.0 connector set. The separate
[provider publication catalog](../../plugins/manager/publication-catalog.json) lists native
provider artifacts assembled for release. The Host or application must configure a provider,
capability, secrets, egress, and sidecars required by the selected connector; package presence alone
does not enable external I/O. The first-party catalog records whether each connector can run
in-process, through a Host capability, or as a sidecar; published sidecar artifacts are listed
separately in the provider publication catalog.

### What a prepared package needs from the Host

A package that `flektorctl components prepare` installs runs in its own process. The packages differ
in what the Host must supply:

| Packages | Requirement |
| --- | --- |
| `flektor-data-validation`, `flektor-decision-table`, `flektor-reconcile` | None |
| `flektor-http` | None for requests without secrets: the package serves its own provider. See the [guide](18-05-http.md) |
| `flektor-s3`, `flektor-ssh`, `flektor-kubernetes`, `flektor-data-plane` | A provider. Without it, the Host does not start and names the package and the capability |
| `flektor-cache`, `flektor-sql`, `flektor-messaging`, `flektor-dataframe`, `flektor-docker`, `flektor-shell`, `flektor-python` | A provider. Without it, the Host starts and the operation fails when it runs |

The Host of the TypeScript SDK supplies the HTTP provider only. A Rust application registers any
provider with `HostComposition::register_connector_provider`.

Connector tests and promotion checks live beside the owning package. Contract behavior belongs in
`connectors/<id>/tests/`; external-I/O behavior belongs in
`connectors/<id>/provider/tests/`. The workspace gates are defined by
[`check.sh scripts`](../../scripts/README.md#validation) and the connector-specific guides.

The `connector growth` gate in `scripts/internal/check_connector_growth.py` keeps the package
baseline aligned with the 1.0 catalog. While a connector is `capability-forwarding`, additions need
an approved exception in `scripts/internal/connector-growth-exceptions.json`. When all catalog
entries are operational, additions or removals update the baseline and catalog together.

## Shared Host capability obligations

When a capability request carries an `effect_key` or idempotency key, the Host service must use it
for deduplication and document the retention boundary. Forwarding alone does not guarantee
exactly-once effects. The service must honor cancellation and deadlines, redact secrets and payloads
from diagnostics, and enforce finite request and response limits. Authorize egress and resolve
opaque secret handles when a request carries network destinations or secret references.

The legacy `CapabilityInvoker::invoke` call does not carry a cancellation context. Bound in-flight
work in the Host service or use a context-aware capability route when the Host exposes one. Each
connector guide records its operation-specific limits, errors, fixtures, and Host examples.
Operator descriptor changes also update the [generated operation catalog](../../contracts/1.0.0/operation-catalog.json)
and its authoring example. Regenerate and check it through the
[`operation-catalog` scope](../../scripts/README.md#generated-files).
