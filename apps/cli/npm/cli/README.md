# @flektor-io/cli

Installs `flektorctl`, the command-line interface for operating Flektor hosts.

```sh
npm install -g @flektor-io/cli
flektorctl --help
```

A project install also works, with `npx flektorctl`. Node or Bun starts the native binary of the
platform, from one of the `@flektor-io/cli-<target>` optional dependencies. Nothing is built or
downloaded after installation, so do not install with `--omit=optional`.

See the [command reference](https://github.com/flektor-io/flektor/blob/main/docs/reference/cli.md).
