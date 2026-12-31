# Flektor CLI

`flektor-cli` provides `flektorctl`, the command-line interface for operating Flektor hosts.

```sh
cargo install flektor-cli --locked
flektorctl --help
```

The native `flektor-server` is built with `--features server`. The library of this package is not a
compatibility promise.

The npm distribution, `@flektor-io/cli`, is in `npm/`.

- [Command reference](https://github.com/flektor-io/flektor/blob/main/docs/reference/cli.md) for syntax, JSON output, and exit codes.
- [CLI operations guide](https://github.com/flektor-io/flektor/blob/main/docs/operations/cli.md) for setup and operational examples.

Run `cargo run --locked -p flektor-cli --bin flektorctl -- --help` from the workspace root.
Update the generated command reference with `./scripts/sync_generated.sh --write --only cli`.
