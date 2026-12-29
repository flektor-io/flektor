# VS Code configuration

Optional shared settings. Every build and check also works without an editor.

## Owns

- `extensions.json`: recommends rust-analyzer, CodeLLDB and the Bun extension.
- `launch.json`: an LLDB configuration for `flektor-engine-host`.
- `tasks.json`: tasks that prepare the debug environment and watch the TypeScript SDK.

The debug configuration and the first two tasks expect a `flektor-api` checkout next to this repository.

## Depends on

The toolchain pinned in `rust-toolchain.toml` and the [repository scripts](../scripts/README.md).

## Does not own

Product behavior or personal editor preferences.
