# Operating `flektorctl`

`flektorctl` is an optional workspace binary. It does not install or configure a Host, and the
published `flektor-sdk` package does not depend on it. The repository currently has no standalone
CLI release artifact; build it from a reviewed checkout with the pinned workspace toolchain:

```sh
cargo build --locked --release -p flektor-app-cli --bin flektorctl
install -m 0755 target/release/flektorctl "$HOME/.local/bin/flektorctl"
```

To update it, check out the intended commit, rebuild with the same command, and replace the
installed binary. `flektor-app-cli` is marked `publish = false`; this procedure does not publish a
crate or change the SDK package.

## Authentication and scope

Operational commands use authenticated remote gRPC clients. Set the engine endpoint and bearer
token through the environment or a saved context; the flags remain available for one-off use:

```sh
export FLEKTOR_ENDPOINT=https://host.example
export FLEKTOR_ORGANIZATION=acme
export FLEKTOR_PROJECT=default
export FLEKTOR_ENVIRONMENT=production
: "${FLEKTOR_TOKEN:?load this variable from your secret store}"
flektorctl execution query --workflow-id invoices --output json
```

Host Admin commands use a separate endpoint and credential:

```sh
export FLEKTOR_ADMIN_ENDPOINT=https://host.example
: "${FLEKTOR_ADMIN_AUTH_TOKEN:?load this variable from your secret store}"
flektorctl host status --output json
```

Do not put credentials in scripts, saved command examples, or diagnostic output. The CLI sends
credentials only as bearer metadata and does not include them in mutation receipts. Commands that
read local snapshots are diagnostics, not remote operational
commands.

## Mutation safety

Pass the current expected revision for compare-and-set mutations and a stable `--command-id` when
you need to retry delivery. If omitted, the CLI generates the ID once for that invocation and
prints it in the result. A code `5` means a mutation may have committed but its response was lost;
do not repeat the mutation until its receipt has been checked. The CLI never retries a mutation
automatically.

The Host Control and Host Admin APIs provide exact receipt queries by command ID, shown in the
error message for uncertain mutations. For schedules, query the original command and its kind:
`flektorctl schedule receipt nightly --command-id schedule-create-1 --kind write`. Use `write` for
CRUD/state changes and `occurrences` for trigger/backfill. The receipt records its principal and
expected revision. Create uses revision `0`; backfill requires `--expected-revision`.
Mutation JSON also reports the authenticated principal, expected revision, and observed applied
revision when the Host receipt provides them. A static Host bearer credential is represented by a
stable digest-based service subject; the credential itself is never returned. Legacy receipts that
predate this metadata remain explicitly unavailable rather than receiving an inferred principal.
Migration Apply failures show the exact query using the execution and command IDs, so recovery does
not depend on receiving a migration ID. Deployment listings accept `--page-token` and return
`nextPageToken`; pass that token to fetch another bounded page.

Batch operations use a required preview digest and a command ID. On an uncertain Apply or control
response, query the receipt by that exact command ID before retrying. Each pause, resume, or cancel
uses the current expected batch revision and a new command ID. The [batch operations guide](batch-recovery.md)
covers pinned selectors, migration blockers, startup recovery, the failure breaker, and retention.

## Output and exit status

`--output json` emits a versioned `{ "schemaVersion": 1, "command": "...", "data": ... }`
object. Stream commands emit one such object per line. `--output table` and `name` are intended for
operators; `jsonpath=...` selects from the command's `data` object. Data goes to stdout. Errors and
lag warnings go to stderr. Color is disabled when stdout is not a terminal, `NO_COLOR` is set, or
`--no-color` is passed. Text output remains plain and lets the terminal wrap lines at its available
width; machine-readable JSON is independent of terminal settings.

| Code | Meaning |
|---:|---|
| 0 | Success |
| 1 | Usage or invalid input |
| 2 | Authentication or authorization failure |
| 3 | Resource not found |
| 4 | Conflict or stale revision |
| 5 | Mutation result uncertain |
| 6 | Host unavailable or retryable failure |
| 7 | Internal Host or CLI failure |

See the generated [CLI reference](../reference/cli.md) for the complete command syntax and examples.
