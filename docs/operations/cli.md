# Operating `flektorctl`

`flektorctl` is an optional binary. It does not install or configure a Host, and the published
`flektor-sdk` package does not depend on it. From version 0.2.0, install it from crates.io or npm:

```sh
cargo install flektor-cli --locked        # builds from source
npm install -g @flektor-io/cli            # installs the released binary
```

A project install of the npm package also works, with `npx flektorctl`. Node or Bun starts the
native binary of the platform. To update, run the same command again.

To build from a reviewed checkout with the pinned workspace toolchain instead:

```sh
cargo build --locked --release -p flektor-cli --bin flektorctl
install -m 0755 target/release/flektorctl "$HOME/.local/bin/flektorctl"
```

`flektor-server` is not part of the default installation. Add `--features server` to
`cargo install` or `cargo build` to get it.

Shell completion comes from the binary itself, for example
`flektorctl completion bash > ~/.local/share/bash-completion/completions/flektorctl`. `zsh`, `fish`,
and `powershell` are also supported.

## First execution

```sh
flektorctl dev                                             # terminal 1
flektorctl workflow validate order.yaml                    # terminal 2
flektorctl --context dev execution start order.yaml --input '{"orderId":"A-1"}'
flektorctl --context dev execution explain @latest
```

`dev` starts a local Host whose data stays in memory. While it runs, other terminals reach it
through the `dev` context; its session token is stored in the private context file and never
printed. `@latest` names the newest execution in the scope. `flektorctl operator list` and
`flektorctl operator explain <name>` describe the operators that nodes can use.

`flektorctl doctor` checks the configuration, context, connection, credentials, contract version,
and permissions, and stops at the first failure. It changes nothing.

## Authentication and scope

Operational commands use authenticated remote gRPC clients. Set the engine endpoint and bearer
token through the environment or a saved context; the flags remain available for one-off use:

```sh
export FLEKTOR_ENDPOINT=https://host.example
export FLEKTOR_ORGANIZATION=acme
export FLEKTOR_PROJECT=default
export FLEKTOR_ENVIRONMENT=production
: "${FLEKTOR_TOKEN:?load this variable from your secret store}"
flektorctl execution list --workflow-id invoices --output json
```

A context stores the same values under a name. `context set` changes only the fields given, and
`--unset` removes one. Prefer `--token-file` or `--token-stdin` to `--token`, because other users of
the machine can see command arguments:

```sh
flektorctl context set production --type grpc --endpoint https://host.example \
  --organization acme --token-file token.txt
flektorctl context use production
```

A flag takes precedence over its environment variable, which takes precedence over the context.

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

Commands that are hard to undo ask for confirmation: cancel, terminate, reset, restart, migration
and batch apply, schedule delete, Host drain, and configuration rollback. Pass `--yes` in a script.
Applying an organization offboarding requires the organization name, typed or in `--confirm`.
`flektorctl` never asks a question without a terminal; it fails instead.

Without `--expected-revision`, execution and schedule commands show the current state in a terminal
and ask before they use its revision. A script must pass `--expected-revision`, or accept the
current one with `--use-current-revision`. `host` commands always require an explicit revision.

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
object. Stream commands emit one such object per line. `jsonpath=...` selects from the command's
`data` object, and `name` prints only identifiers, one per line. The default is `table`: aligned
columns in a terminal, and tab-separated columns with absolute times in a pipe.

Data goes to stdout. Errors, progress, and suggested next steps go to stderr; `--quiet` hides
everything except errors. With `--output json`, an error is one JSON object with a stable `code`, a
`message`, a `hint`, and the `exitCode`. Color is disabled when stdout is not a terminal, `NO_COLOR`
is set, or `--no-color` is passed. `--ascii` replaces the symbols and `--plain` prints lines instead
of redrawing them, which suits screen readers and logs.

List commands return one page and name the option for the next one; `--all` reads every page.
`--timeout` limits each answer, and the whole wait in `execution start`, `wait`, and `watch`. When a
wait ends early or is interrupted, the execution continues.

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
| 8 | The command worked, but the execution did not succeed (`execution start`, `wait`, `watch`) |

See the generated [CLI reference](../reference/cli.md) for the complete command syntax and examples.
