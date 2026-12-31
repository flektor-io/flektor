# Component development loops

Start in the package that owns the changed behavior, run a focused test, then use the relevant
integration evidence. Replace `<filter>` with a test name that exercises the edited behavior.
`./scripts/check.sh plan` gives an advisory owner and validation selection for the current worktree.

The Rust SDK has six direct package owners. The packages under `engine/` contain implementation or
canonical contracts; their directory modules are not forwarding packages.

| Area | Owner package(s) | First feedback | Focused tests | Integration evidence | Sensitive invariants |
| --- | --- | --- | --- | --- | --- |
| Domain and ports | `flektor-contracts` | `./scripts/check.sh fast flektor-contracts` | `cargo test -p flektor-contracts --lib --locked <filter>` | `./scripts/check.sh api`, `./scripts/check.sh contracts` | canonical bytes, error codes, persisted state |
| Core authoring and kernel | `flektor-core` | `./scripts/check.sh fast flektor-core` | `cargo test -p flektor-core --lib --locked <filter>` | `./scripts/check.sh api`, `./scripts/check.sh generated` | deterministic expressions, validation, kernel protocol |
| Runtime | `flektor-runtime` | `./scripts/check.sh fast flektor-runtime` | `cargo test -p flektor-runtime --lib --locked <filter>` | `./scripts/check.sh affected flektor-runtime` | replay, fencing, idempotency, cancellation, scheduling |
| Host composition and PostgreSQL storage | `flektor-host` | `./scripts/check.sh fast flektor-host` | `cargo test -p flektor-host --lib --locked <filter>`; PostgreSQL: `cargo test -p flektor-host --features postgres --test postgres --locked <filter>` | `./scripts/check.sh api`, `./scripts/check.sh workers`; PostgreSQL tests require Docker; `./scripts/check.sh conformance` | authentication, secrets, migrations, transactions, fencing, replay, protocol compatibility |
| Provider test fixtures | `flektor-hosting-testkit` | `./scripts/check.sh fast flektor-hosting-testkit` | `cargo test -p flektor-hosting-testkit --lib --locked <filter>` | Provider-specific focused tests | deterministic provider fault fixtures |
| Neutral plugin contract | `flektor-plugin-sdk` | `./scripts/check.sh fast flektor-plugin-sdk` | `cargo test -p flektor-plugin-sdk --lib --locked <filter>` | `./scripts/check.sh contracts`, `./scripts/check.sh api` | serialized plugin contracts and verification |
| Product facade | `flektor-sdk` | `./scripts/check.sh fast flektor-sdk` | `cargo test -p flektor-sdk --lib --locked <filter>` | `./scripts/check.sh api`, `./scripts/check.sh sdk-features`, `./scripts/check.sh published-sdk` | public API, feature defaults, canonical contracts |
| TypeScript authoring Wasm bindings | `flektor-sdk-wasm-authoring` | `cargo check -p flektor-sdk-wasm-authoring --target wasm32-unknown-unknown --locked` | `cargo test -p flektor-sdk-wasm-authoring --lib --locked` | `cd sdk/typescript && bun run test:wasm`; `bun run check:wasm:package` | bounded coverage analysis and shared fixture parity |
| Connector contracts and providers | `flektor-connector-cache`, `flektor-connector-cache-provider`, `flektor-connector-data-plane`, `flektor-connector-data-plane-provider`, `flektor-connector-data-validation`, `flektor-connector-data-validation-provider`, `flektor-connector-dataframe`, `flektor-connector-dataframe-provider`, `flektor-connector-decision-table`, `flektor-connector-decision-table-provider`, `flektor-connector-docker`, `flektor-connector-docker-provider`, `flektor-connector-http`, `flektor-connector-http-provider`, `flektor-connector-kubernetes`, `flektor-connector-kubernetes-provider`, `flektor-connector-messaging`, `flektor-connector-messaging-provider`, `flektor-connector-python`, `flektor-connector-python-provider`, `flektor-connector-reconcile`, `flektor-connector-reconcile-provider`, `flektor-connector-s3`, `flektor-connector-s3-provider`, `flektor-connector-shell`, `flektor-connector-shell-provider`, `flektor-connector-sql`, `flektor-connector-sql-provider`, `flektor-connector-ssh`, `flektor-connector-ssh-provider`, `rdkafka` | `./scripts/check.sh fast <connector>` | `cargo test -p <connector> -p <provider> --lib --locked <filter>` | `./scripts/check.sh api`; service-backed promotion tests where required | effect declaration, retries, idempotency, provider I/O |
| Infrastructure adapters | `flektor-infrastructure-audit`, `flektor-infrastructure-control-redis`, `flektor-infrastructure-identity-oidc`, `flektor-infrastructure-queue-kafka`, `flektor-infrastructure-secrets-vault`, `flektor-infrastructure-telemetry` | `./scripts/check.sh fast <package>` | `cargo test -p <package> --lib --locked <filter>` | `./scripts/check.sh affected <package>`; external services where required | resource lifecycle, secret handling, persistence |
| Apps and scenarios | `flektor-app-benchmarks`, `flektor-app-benchmarks-cluster-tests`, `flektor-app-benchmarks-runtime-loom-tests`, `flektor-cli`, `flektor-app-component-runner`, `flektor-app-conformance-host`, `flektor-app-loopback`, `flektor-app-process-launcher`, `flektor-app-playground` | `./scripts/check.sh fast <package>` | `cargo test -p <package> --lib --locked <filter>` | Playground, loopback, process-launcher, cluster, and Loom suites as applicable | FFI ownership, transport authentication, lifecycle |
| Operation catalog tooling | `flektor-operation-catalog-exporter` | `cargo check -p flektor-operation-catalog-exporter --locked` | `cargo test -p flektor-operation-catalog-exporter --lib --locked <filter>` | `./scripts/check.sh generated`, `./scripts/check.sh contracts` | generated operation catalog and contract consistency |
| TypeScript SDK | No Cargo package | `cd sdk/typescript/packages/client && bun run typecheck` | `cd sdk/typescript/packages/client && bun run test` | `./scripts/check.sh contracts` and cross-language fixtures | wire compatibility and generated declarations |
| Versioned contracts | No Cargo package | `./scripts/check.sh contracts` | `./scripts/check.sh contracts` | `./scripts/check.sh proto-breaking`, cross-language fixtures | serialized values, schema and protobuf compatibility |
| Documentation | No Cargo package | `./scripts/check.sh docs-prose` | `./scripts/check.sh docs-snippets` for executable examples; `./scripts/check.sh docs` for complete documentation checks | Run the relevant generator when generated prose is affected | public behavior and source links |

Package boundaries and allowed dependency direction are defined in
[repository architecture](../../ARCHITECTURE.md). Use the
[repository scripts](../../scripts/README.md) for supported commands.

`cargo test` exits successfully when a filter matches no test. Read the reported count: a run with
`0 passed` is not coverage.

The two partial documentation lanes do not replace `./scripts/check.sh docs` for permanent
Markdown. `docs-prose --paths` selects link inputs only; the language check still scans its full
configured scope. `docs-snippets` checks all configured Rust examples and accepts no path filter.

For a pull request against `main`, open the `Cargo change selection` summary in the
`Rust quality` workflow to see which packages CI selected. If the change is documentation-only
and selects no Cargo packages, the `Documentation validation` job runs the full docs check.
