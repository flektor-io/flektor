# flektorctl

This file is generated from the Clap command model. Run `./scripts/sync_generated.sh --write --only cli` after changing the CLI.

Identical options shared by every command are listed once under `flektorctl` below. Each
command lists its additional or differing options; use `--help` for the complete output.

## `flektorctl`

```text
Operate Flektor executions over ControlService

Usage: flektorctl [OPTIONS] <COMMAND>

Commands:
  context
  workflow
  execution   [alias: x]
  host
  storage
  worker
  queue
  schedule
  info
  run
  list
  get
  control
  register
  snapshot
  plugin
  components
  dev
  help        Print this message or the help of the given subcommand(s)

Options:
      --endpoint <ENDPOINT>
      --token <TOKEN>
      --context <CONTEXT>
      --config <CONFIG>
      --project <PROJECT>
      --environment <ENVIRONMENT>
      --organization <ORGANIZATION>  Organization scope
      --run-id <RUN_ID>
      --data-dir <DATA_DIR>
      --output <OUTPUT>              [default: name]
      --no-color
  -h, --help                         Print help
  -V, --version                      Print version
```

## `flektorctl dev`

```text
Usage: flektorctl dev [OPTIONS]

Options:
      --grpc-bind <GRPC_BIND>        [default: 127.0.0.1:50051]
      --http-bind <HTTP_BIND>        [default: 127.0.0.1:3000]
      --watch <WATCH>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl context`

```text
Usage: flektorctl context [OPTIONS] <COMMAND>

Commands:
  current
  list
  use
  set
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl context current`

```text
Usage: flektorctl context current [OPTIONS]

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl context list`

```text
Usage: flektorctl context list [OPTIONS]

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl context use`

```text
Usage: flektorctl context use [OPTIONS] <NAME>

Arguments:
  <NAME>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl context set`

```text
Usage: flektorctl context set [OPTIONS] --type <KIND> <NAME>

Arguments:
  <NAME>

Options:
      --type <KIND>                  [possible values: local, grpc]
      --organization <ORGANIZATION>
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow`

```text
Usage: flektorctl workflow [OPTIONS] <COMMAND>

Commands:
  validate
  validate-decision-table-asset
  register
  digest
  explain
  diff
  check-replay
  tag
  disable
  enable
  versions
  help                           Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow validate`

```text
Usage: flektorctl workflow validate [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --remote
      --level <LEVEL>                [default: structural] [possible values: structural, catalog, semantic]
      --allow <ALLOW>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow register`

```text
Usage: flektorctl workflow register [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --kind <KIND>                  [default: graph] [possible values: graph, code]
      --workflow-id <WORKFLOW_ID>
      --version <VERSION>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow digest`

```text
Usage: flektorctl workflow digest [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow explain`

```text
Usage: flektorctl workflow explain [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --format <FORMAT>              [default: name] [possible values: name, json, mermaid]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow diff`

```text
Usage: flektorctl workflow diff [OPTIONS] <BASE_DEFINITION_FILE> <TARGET_DEFINITION_FILE>

Arguments:
  <BASE_DEFINITION_FILE>
  <TARGET_DEFINITION_FILE>

Options:
      --include-values
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl workflow tag`

```text
Usage: flektorctl workflow tag [OPTIONS] --to <TO> --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <TAG>

Arguments:
  <WORKFLOW_ID>
  <TAG>

Options:
      --to <TO>
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl workflow disable`

```text
Usage: flektorctl workflow disable [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <VERSION>

Arguments:
  <WORKFLOW_ID>
  <VERSION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl workflow enable`

```text
Usage: flektorctl workflow enable [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <VERSION>

Arguments:
  <WORKFLOW_ID>
  <VERSION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl workflow versions`

```text
Usage: flektorctl workflow versions [OPTIONS] <WORKFLOW_ID>

Arguments:
  <WORKFLOW_ID>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --after <AFTER>
      --limit <LIMIT>                    [default: 50]
      --organization <ORGANIZATION>      Organization scope
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help
```

## `flektorctl snapshot`

```text
Usage: flektorctl snapshot [OPTIONS] <COMMAND>

Commands:
  export
  verify
  import
  help    Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl snapshot export`

```text
Usage: flektorctl snapshot export [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --out <OUT>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl snapshot verify`

```text
Usage: flektorctl snapshot verify [OPTIONS] <PATH>

Arguments:
  <PATH>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl snapshot import`

```text
Usage: flektorctl snapshot import [OPTIONS] <PATH>

Arguments:
  <PATH>

Options:
      --policy <POLICY>              [default: skip-existing] [possible values: skip-existing, overwrite-if-newer]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin`

```text
Usage: flektorctl plugin [OPTIONS] <COMMAND>

Commands:
  list
  inspect
  install
  run
  init      Create a connector project in a new directory
  test      Run the project fixtures against the built executable
  validate  Check the identity, descriptors, and permissions of the built executable
  package   Write a local, unsigned package archive
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin list`

```text
Usage: flektorctl plugin list [OPTIONS]

Options:
      --root <ROOT>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin inspect`

```text
Usage: flektorctl plugin inspect [OPTIONS] <PACKAGE_PATH>

Arguments:
  <PACKAGE_PATH>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin install`

```text
Usage: flektorctl plugin install [OPTIONS] <ARCHIVE>

Arguments:
  <ARCHIVE>

Options:
      --root <ROOT>
      --accept-permissions-hash <SHA256>
      --trust-root-key <HEX>
      --organization <ORGANIZATION>       Organization scope
      --output <OUTPUT>                   [default: name]
  -h, --help                              Print help
```

## `flektorctl plugin run`

```text
Usage: flektorctl plugin run [OPTIONS] <PACKAGE_PATH>

Arguments:
  <PACKAGE_PATH>

Options:
      --operator <OPERATOR>
      --input <INPUT>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin init`

```text
Create a connector project in a new directory

Usage: flektorctl plugin init [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Directory to create. It must not exist or must be empty

Options:
      --package-id <PACKAGE_ID>      Package identity in lowercase letters, digits, and hyphens [default: the directory name]
      --sdk-source <CHECKOUT>        Flektor source checkout that supplies packages that are not in a registry
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin test`

```text
Run the project fixtures against the built executable

Usage: flektorctl plugin test [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>      Built executable [default: the release build in the project target directory]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin validate`

```text
Check the identity, descriptors, and permissions of the built executable

Usage: flektorctl plugin validate [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>      Built executable [default: the release build in the project target directory]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl plugin package`

```text
Write a local, unsigned package archive

Usage: flektorctl plugin package [OPTIONS] --out <DIRECTORY> <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>      Built executable [default: the release build in the project target directory]
      --out <DIRECTORY>              Directory for the archive
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl components`

```text
Usage: flektorctl components [OPTIONS] <COMMAND>

Commands:
  prepare
  verify
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl components prepare`

```text
Usage: flektorctl components prepare [OPTIONS] --project-file <PROJECT_FILE> --target <TARGETS> --bundle <BUNDLE>

Options:
      --project-file <PROJECT_FILE>
      --target <TARGETS>
      --bundle <BUNDLE>
      --cache <CACHE>
      --lock <LOCK>
      --consent-store <CONSENT_STORE>
      --update
      --offline
      --accept-grants-hash <SHA256>
      --organization <ORGANIZATION>    Organization scope
      --output <OUTPUT>                [default: name]
  -h, --help                           Print help
```

## `flektorctl components verify`

```text
Usage: flektorctl components verify [OPTIONS] --project-file <PROJECT_FILE> --lock <LOCK> --cache <CACHE>

Options:
      --project-file <PROJECT_FILE>
      --lock <LOCK>
      --cache <CACHE>
      --consent-store <CONSENT_STORE>
      --organization <ORGANIZATION>    Organization scope
      --output <OUTPUT>                [default: name]
  -h, --help                           Print help
```

## `flektorctl execution`

```text
Usage: flektorctl execution [OPTIONS] <COMMAND>

Commands:
  start
  list
  query
  count
  get
  trace
  explain
  capture
  timeline
  journal
  watch
  pause
  resume
  cancel
  terminate
  retry
  migrate
  repin
  batch
  control
  breakpoint
  reset
  restart-as-new
  signal
  publish-event
  receipt
  pending
  node-test
  export-replay
  help            Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution start`

```text
Usage: flektorctl execution start [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --input <INPUT>
      --id <ID>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution list`

```text
Usage: flektorctl execution list [OPTIONS]

Options:
      --limit <LIMIT>                [default: 50]
      --cursor <CURSOR>
      --workflow-id <WORKFLOW_ID>
      --status <STATUSES>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution query`

```text
Usage: flektorctl execution query [OPTIONS]

Options:
      --limit <LIMIT>                [default: 50]
      --cursor <CURSOR>
      --workflow-id <WORKFLOW_IDS>
      --status <STATUSES>
      --trace-id <TRACE_ID>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl execution query --workflow-id invoices --status RUNNING --limit 50 --output json
```

## `flektorctl execution count`

```text
Usage: flektorctl execution count [OPTIONS]

Options:
      --workflow-id <WORKFLOW_IDS>
      --pinned-version <PINNED_WORKFLOW_VERSIONS>
      --pinned-build-id <PINNED_BUILD_IDS>
      --status <STATUSES>
      --organization <ORGANIZATION>                Organization scope
      --output <OUTPUT>                            [default: name]
  -h, --help                                       Print help

Examples:
  flektorctl execution count --workflow-id invoices --status FAILED --output json
```

## `flektorctl execution get`

```text
Usage: flektorctl execution get [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution timeline`

```text
Usage: flektorctl execution timeline [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reverse
      --follow
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution journal`

```text
Usage: flektorctl execution journal [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --limit <LIMIT>                [default: 256]
      --cursor <CURSOR>
      --reverse
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl execution journal exec-123 --limit 100 --output json
```

## `flektorctl execution watch`

```text
Usage: flektorctl execution watch [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --after-cursor <AFTER_CURSOR>  [default: 0]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution pause`

```text
Usage: flektorctl execution pause [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution resume`

```text
Usage: flektorctl execution resume [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution cancel`

```text
Usage: flektorctl execution cancel [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution terminate`

```text
Usage: flektorctl execution terminate [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution retry`

```text
Usage: flektorctl execution retry [OPTIONS] --node <NODE> --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --node <NODE>
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl execution retry exec-123 --node charge --expected-revision 12 --command-id retry-001
```

## `flektorctl execution migrate`

```text
Usage: flektorctl execution migrate [OPTIONS] <COMMAND>

Commands:
  plan
  apply
  receipt
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0
  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001
```

## `flektorctl execution migrate plan`

```text
Usage: flektorctl execution migrate plan [OPTIONS] --execution-id <EXECUTION_ID> --target-version <TARGET_VERSION>

Options:
      --execution-id <EXECUTION_ID>
      --target-version <TARGET_VERSION>
      --transform-digest <TRANSFORM_DIGEST>  [default: ""]
      --organization <ORGANIZATION>          Organization scope
      --output <OUTPUT>                      [default: name]
  -h, --help                                 Print help

Examples:
  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0
```

## `flektorctl execution migrate apply`

```text
Usage: flektorctl execution migrate apply [OPTIONS] --execution-id <EXECUTION_ID> --plan-digest <PLAN_DIGEST> --plan-expires-at <PLAN_EXPIRES_AT> --target-version <TARGET_VERSION> --expected-revision <EXPECTED_REVISION>

Options:
      --execution-id <EXECUTION_ID>
      --plan-digest <PLAN_DIGEST>
      --plan-expires-at <PLAN_EXPIRES_AT>
      --target-version <TARGET_VERSION>
      --transform-digest <TRANSFORM_DIGEST>    [default: ""]
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001
```

## `flektorctl execution migrate receipt`

```text
Usage: flektorctl execution migrate receipt [OPTIONS]

Options:
      --migration-id <MIGRATION_ID>
      --execution-id <EXECUTION_ID>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl execution migrate receipt --migration-id migration-001
  flektorctl execution migrate receipt --execution-id exec-123 --command-id migration-001
```

## `flektorctl execution repin`

```text
Usage: flektorctl execution repin [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl execution repin exec-123 --expected-revision 41 --command-id repin-001
```

## `flektorctl execution batch`

```text
Usage: flektorctl execution batch [OPTIONS] <COMMAND>

Commands:
  preview
  apply
  status
  pause
  resume
  cancel
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl execution batch preview --action rerun-from-failed-node --failed-node charge
  flektorctl execution batch preview --action migrate --target-version 2.0.0 --workflow-id invoices --pinned-version 1.0.0
  flektorctl execution batch apply --preview-id preview-123 --preview-digest sha256:... --command-id batch-001
  flektorctl execution batch status --command-id batch-001
```

## `flektorctl execution batch preview`

```text
Usage: flektorctl execution batch preview [OPTIONS] --action <ACTION>

Options:
      --action <ACTION>
          [possible values: rerun-from-failed-node, restart-as-new, migrate, cancel, terminate]
      --target-version <TARGET_VERSION>

      --reason <REASON>

      --workflow-id <WORKFLOW_ID>

      --pinned-version <PINNED_VERSION>

      --pinned-build-id <PINNED_BUILD_ID>

      --status <STATUSES>

      --error-code <ERROR_CODES>

      --error-class <ERROR_CLASSES>

      --failed-node <FAILED_NODE>

      --finished-after <FINISHED_AFTER>

      --finished-before <FINISHED_BEFORE>

      --limit <LIMIT>
          [default: 50]
      --command-id <COMMAND_ID>







      --organization <ORGANIZATION>
          Organization scope


      --output <OUTPUT>
          [default: name]

  -h, --help
          Print help
```

## `flektorctl execution batch apply`

```text
Usage: flektorctl execution batch apply [OPTIONS] --preview-id <PREVIEW_ID> --preview-digest <PREVIEW_DIGEST>

Options:
      --preview-id <PREVIEW_ID>
      --preview-digest <PREVIEW_DIGEST>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>      Organization scope
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help
```

## `flektorctl execution batch status`

```text
Usage: flektorctl execution batch status [OPTIONS]

Options:
      --batch-id <BATCH_ID>
      --command-id <COMMAND_ID>
      --cursor <CURSOR>
      --limit <LIMIT>                [default: 50]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution batch pause`

```text
Usage: flektorctl execution batch pause [OPTIONS] --expected-revision <EXPECTED_REVISION> <BATCH_ID>

Arguments:
  <BATCH_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution batch resume`

```text
Usage: flektorctl execution batch resume [OPTIONS] --expected-revision <EXPECTED_REVISION> <BATCH_ID>

Arguments:
  <BATCH_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution batch cancel`

```text
Usage: flektorctl execution batch cancel [OPTIONS] --expected-revision <EXPECTED_REVISION> <BATCH_ID>

Arguments:
  <BATCH_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution control`

```text
Usage: flektorctl execution control [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID> <ACTION>

Arguments:
  <EXECUTION_ID>
  <ACTION>        [possible values: pause, resume, cancel, terminate]

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution breakpoint`

```text
Usage: flektorctl execution breakpoint [OPTIONS] <COMMAND>

Commands:
  resume
  help    Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution breakpoint resume`

```text
Usage: flektorctl execution breakpoint resume [OPTIONS] --node <NODE> --mode <MODE> --expected-revision <EXPECTED_REVISION> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --node <NODE>
      --mode <MODE>                            [possible values: node, prefix]
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution reset`

```text
Usage: flektorctl execution reset [OPTIONS] --up-to-sequence <UP_TO_SEQUENCE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --up-to-sequence <UP_TO_SEQUENCE>
      --dry-run
      --preview-digest <PREVIEW_DIGEST>
      --preview-expires-at <PREVIEW_EXPIRES_AT>
      --expected-revision <EXPECTED_REVISION>    [default: 0]
      --reason <REASON>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>              Organization scope
      --output <OUTPUT>                          [default: name]
  -h, --help                                     Print help
```

## `flektorctl execution restart-as-new`

```text
Usage: flektorctl execution restart-as-new [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --dry-run
      --up-to-sequence <UP_TO_SEQUENCE>
      --target-definition <TARGET_DEFINITION>
      --target-version <TARGET_VERSION>
      --state-key <STATE_KEY>
      --invocation-output <INVOCATION_OUTPUT>
      --promise-view <PROMISE_VIEW>
      --expected-revision <EXPECTED_REVISION>    [default: 0]
      --reason <REASON>
      --command-id <COMMAND_ID>
      --preview-digest <PREVIEW_DIGEST>
      --preview-expires-at <PREVIEW_EXPIRES_AT>
      --organization <ORGANIZATION>              Organization scope
      --output <OUTPUT>                          [default: name]
  -h, --help                                     Print help
```

## `flektorctl execution signal`

```text
Usage: flektorctl execution signal [OPTIONS] --node <NODE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --node <NODE>
      --payload <PAYLOAD>                      [default: {}]
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>  [default: 0]
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution publish-event`

```text
Usage: flektorctl execution publish-event [OPTIONS] --event-name <EVENT_NAME> --correlation-key <CORRELATION_KEY>

Options:
      --event-id <EVENT_ID>
      --event-name <EVENT_NAME>
      --correlation-key <CORRELATION_KEY>
      --payload <PAYLOAD>                  [default: {}]
      --occurred-at <OCCURRED_AT>
      --organization <ORGANIZATION>        Organization scope
      --output <OUTPUT>                    [default: name]
  -h, --help                               Print help
```

## `flektorctl execution receipt`

```text
Usage: flektorctl execution receipt [OPTIONS] <EXECUTION_ID> <COMMAND_ID>

Arguments:
  <EXECUTION_ID>
  <COMMAND_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution pending`

```text
Usage: flektorctl execution pending [OPTIONS] <COMMAND>

Commands:
  status
  hold
  release
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution pending status`

```text
Usage: flektorctl execution pending status [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl execution pending hold`

```text
Usage: flektorctl execution pending hold [OPTIONS] --gate-id <GATE_ID> --reason <REASON> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --gate-id <GATE_ID>
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>  [default: 0]
      --idempotency-key <IDEMPOTENCY_KEY>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution pending release`

```text
Usage: flektorctl execution pending release [OPTIONS] --gate-id <GATE_ID> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --gate-id <GATE_ID>
      --expected-revision <EXPECTED_REVISION>  [default: 0]
      --idempotency-key <IDEMPOTENCY_KEY>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution node-test`

```text
Usage: flektorctl execution node-test [OPTIONS] --draft-id <DRAFT_ID> --node-id <NODE_ID>

Options:
      --draft-id <DRAFT_ID>
      --node-id <NODE_ID>
      --event <EVENT>                          [default: {}]
      --node-context <node_context>            [default: {}]
      --config-override <CONFIG_OVERRIDE>      [default: {}]
      --variables <VARIABLES>                  [default: {}]
      --upstream-outputs <UPSTREAM_OUTPUTS>    [default: {}]
      --timeout-ms <TIMEOUT_MS>                [default: 30000]
      --use-node-policy
      --expected-revision <EXPECTED_REVISION>  [default: 0]
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl execution export-replay`

```text
Usage: flektorctl execution export-replay [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --out <OUT>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host`

```text
Usage: flektorctl host [OPTIONS] <COMMAND>

Commands:
  status
  pause
  resume
  drain
  usage
  organization
  quota
  token
  egress
  operators
  config
  ingress
  deployment
  receipt
  help          Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host status`

```text
Usage: flektorctl host status [OPTIONS]

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>      Organization scope
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help

Examples:
  flektorctl host status --admin-endpoint https://host.example
```

## `flektorctl host pause`

```text
Usage: flektorctl host pause [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl host pause --admin-endpoint https://host.example --expected-revision 7 --reason maintenance
```

## `flektorctl host resume`

```text
Usage: flektorctl host resume [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl host resume --admin-endpoint https://host.example --expected-revision 8 --reason recovered
```

## `flektorctl host drain`

```text
Usage: flektorctl host drain [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --deadline-ms <DEADLINE_MS>              [default: 30000]
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl host drain --admin-endpoint https://host.example --expected-revision 8 --reason maintenance --deadline-ms 30000
```

## `flektorctl host usage`

```text
Usage: flektorctl host usage [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --window <WINDOW>                  [default: 24h] [possible values: 1h, 24h, 7d, 30d]
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help

Examples:
  flektorctl host usage --organization acme --window 24h --admin-endpoint https://host.example
```

## `flektorctl host receipt`

```text
Usage: flektorctl host receipt [OPTIONS] <COMMAND_ID>

Arguments:
  <COMMAND_ID>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help

Examples:
  flektorctl host receipt command-001 --admin-endpoint https://host.example
```

## `flektorctl host organization`

```text
Usage: flektorctl host organization [OPTIONS] <COMMAND>

Commands:
  offboard
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host organization offboard`

```text
Usage: flektorctl host organization offboard [OPTIONS] <COMMAND>

Commands:
  preview
  apply
  receipt
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host organization offboard preview`

```text
Usage: flektorctl host organization offboard preview [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --running <RUNNING>                [default: cancel] [possible values: cancel, wait]
      --archive <ARCHIVE>                [default: export] [possible values: export, purge]
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help
```

## `flektorctl host organization offboard apply`

```text
Usage: flektorctl host organization offboard apply [OPTIONS] --organization <ORGANIZATION> --preview-id <PREVIEW_ID> --preview-digest <PREVIEW_DIGEST> --reason <REASON>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --preview-id <PREVIEW_ID>
      --preview-digest <PREVIEW_DIGEST>
      --running <RUNNING>                      [default: cancel] [possible values: cancel, wait]
      --archive <ARCHIVE>                      [default: export] [possible values: export, purge]
      --wait-timeout-ms <WAIT_TIMEOUT_MS>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl host organization offboard receipt`

```text
Usage: flektorctl host organization offboard receipt [OPTIONS] --organization <ORGANIZATION> <PREVIEW_ID>

Arguments:
  <PREVIEW_ID>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help
```

## `flektorctl host quota`

```text
Usage: flektorctl host quota [OPTIONS] <COMMAND>

Commands:
  set
  help  Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host quota set`

```text
Usage: flektorctl host quota set [OPTIONS] --organization <ORGANIZATION> --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --max-concurrent-executions <MAX_CONCURRENT_EXECUTIONS>
      --max-starts-per-minute <MAX_STARTS_PER_MINUTE>
      --max-concurrent-activations <MAX_CONCURRENT_ACTIVATIONS>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --output <OUTPUT>                                          [default: name]
  -h, --help                                                     Print help
```

## `flektorctl host token`

```text
Usage: flektorctl host token [OPTIONS] <COMMAND>

Commands:
  set-accepted
  revoke-session
  help            Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host token set-accepted`

```text
Usage: flektorctl host token set-accepted [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>

      --admin-token <ADMIN_TOKEN>

      --credential-scope <CREDENTIAL_SCOPE>
          [default: admin] [possible values: admin, engine]
      --current-token-env <CURRENT_TOKEN_ENV>

      --next-token-env <NEXT_TOKEN_ENV>

      --next-token-not-after <NEXT_TOKEN_NOT_AFTER>

      --reason <REASON>

      --command-id <COMMAND_ID>

      --expected-revision <EXPECTED_REVISION>







      --organization <ORGANIZATION>
          Organization scope


      --output <OUTPUT>
          [default: name]

  -h, --help
          Print help
```

## `flektorctl host token revoke-session`

```text
Usage: flektorctl host token revoke-session [OPTIONS] --worker-id <WORKER_ID> --session-id <SESSION_ID> --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --worker-id <WORKER_ID>
      --session-id <SESSION_ID>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl host egress`

```text
Usage: flektorctl host egress [OPTIONS] <COMMAND>

Commands:
  apply
  get
  help   Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host egress apply`

```text
Usage: flektorctl host egress apply [OPTIONS] --policy-file <POLICY_FILE> --reason <REASON>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization <ORGANIZATION>
      --policy-file <POLICY_FILE>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl host config`

```text
Usage: flektorctl host config [OPTIONS] <COMMAND>

Commands:
  apply
  status
  rollback
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host config apply`

```text
Usage: flektorctl host config apply [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <SNAPSHOT_FILE>

Arguments:
  <SNAPSHOT_FILE>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl host config status`

```text
Usage: flektorctl host config status [OPTIONS]

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host config rollback`

```text
Usage: flektorctl host config rollback [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <REVISION>

Arguments:
  <REVISION>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl host ingress`

```text
Usage: flektorctl host ingress [OPTIONS] <COMMAND>

Commands:
  reprocess-quarantined
  help                   Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host ingress reprocess-quarantined`

```text
Usage: flektorctl host ingress reprocess-quarantined [OPTIONS] --tenant-id <TENANT_ID> --quarantine-id <QUARANTINE_IDS>... --expected-revision <EXPECTED_REVISION> --reason <REASON>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>

      --admin-token <ADMIN_TOKEN>

      --tenant-id <TENANT_ID>

      --quarantine-id <QUARANTINE_IDS>...

      --expected-state <EXPECTED_STATE>
          [default: quarantined] [possible values: quarantined, failed]
      --expected-revision <EXPECTED_REVISION>

      --reason <REASON>

      --command-id <COMMAND_ID>







      --organization <ORGANIZATION>
          Organization scope


      --output <OUTPUT>
          [default: name]

  -h, --help
          Print help
```

## `flektorctl host deployment`

```text
Usage: flektorctl host deployment [OPTIONS] <COMMAND>

Commands:
  list
  get
  set-state
  set-rollout
  help         Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl host deployment list`

```text
Usage: flektorctl host deployment list [OPTIONS] --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization-id <ORGANIZATION_ID>
      --project-id <PROJECT_ID>
      --limit <LIMIT>                      [default: 100]
      --page-token <PAGE_TOKEN>
      --organization <ORGANIZATION>        Organization scope
      --output <OUTPUT>                    [default: name]
  -h, --help                               Print help

Examples:
  flektorctl host deployment list --organization-id acme --project-id billing --environment production --output table
  flektorctl host deployment list --organization-id acme --project-id billing --environment production --page-token eyJ...
```

## `flektorctl host deployment get`

```text
Usage: flektorctl host deployment get [OPTIONS] --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --deployment <DEPLOYMENT>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --organization-id <ORGANIZATION_ID>
      --project-id <PROJECT_ID>
      --deployment <DEPLOYMENT>
      --organization <ORGANIZATION>        Organization scope
      --output <OUTPUT>                    [default: name]
  -h, --help                               Print help

Examples:
  flektorctl host deployment get --organization-id acme --project-id billing --environment production --deployment invoices
```

## `flektorctl host deployment set-state`

```text
Usage: flektorctl host deployment set-state [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --deployment <DEPLOYMENT> --build-id <BUILD_ID> --state <STATE>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization-id <ORGANIZATION_ID>
      --project-id <PROJECT_ID>
      --deployment <DEPLOYMENT>
      --build-id <BUILD_ID>
      --state <STATE>                          [possible values: ready, draining, retired]
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl host deployment set-state --organization-id acme --project-id billing --environment production --deployment invoices --build-id build-42 --state draining --expected-revision 9 --reason replace-build
```

## `flektorctl host deployment set-rollout`

```text
Usage: flektorctl host deployment set-rollout [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --workflow-id <WORKFLOW_ID> --policy-file <POLICY_FILE>

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --reason <REASON>
      --command-id <COMMAND_ID>
      --expected-revision <EXPECTED_REVISION>
      --organization-id <ORGANIZATION_ID>
      --project-id <PROJECT_ID>
      --workflow-id <WORKFLOW_ID>
      --policy-file <POLICY_FILE>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl host deployment set-rollout --organization-id acme --project-id billing --environment production --workflow-id invoices --policy-file rollout.json --expected-revision 9 --reason promote-canary
```

## `flektorctl worker`

```text
Usage: flektorctl worker [OPTIONS] <COMMAND>

Commands:
  list
  help  Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl worker list`

```text
Usage: flektorctl worker list [OPTIONS]

Options:
      --admin-endpoint <ADMIN_ENDPOINT>
      --admin-token <ADMIN_TOKEN>
      --page-size <PAGE_SIZE>            [default: 100]
      --page-token <PAGE_TOKEN>
      --organization <ORGANIZATION>      Organization scope
      --output <OUTPUT>                  [default: name]
  -h, --help                             Print help

Examples:
  flektorctl worker list --page-size 50 --output table
```

## `flektorctl queue`

```text
Usage: flektorctl queue [OPTIONS] <COMMAND>

Commands:
  status
  help    Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl queue status`

```text
Usage: flektorctl queue status [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl queue status exec-123 --output json
```

## `flektorctl storage`

```text
Usage: flektorctl storage [OPTIONS] <COMMAND>

Commands:
  migrate
  status
  help     Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl storage migrate`

```text
Usage: flektorctl storage migrate [OPTIONS] <COMMAND>

Commands:
  postgres
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl storage migrate postgres`

```text
Usage: flektorctl storage migrate postgres [OPTIONS] --connection-ref <CONNECTION_REF>

Options:
      --connection-ref <CONNECTION_REF>

      --schema <SCHEMA>

      --base <BASE>
          Group of schema modules to start from: `standard` (the default) or `minimal`
      --module <MODULES>
          Schema module to add to the base, such as `promises`. Repeat it for more modules. The output lists in `unconnected` the modules that create tables but add no SDK feature yet
      --secrets-dir <SECRETS_DIR>







      --organization <ORGANIZATION>
          Organization scope


      --output <OUTPUT>
          [default: name]

  -h, --help
          Print help
```

## `flektorctl storage status`

```text
Usage: flektorctl storage status [OPTIONS] <COMMAND>

Commands:
  postgres
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl storage status postgres`

```text
Usage: flektorctl storage status postgres [OPTIONS] --connection-ref <CONNECTION_REF>

Options:
      --connection-ref <CONNECTION_REF>

      --schema <SCHEMA>

      --base <BASE>
          Group of schema modules to start from: `standard` (the default) or `minimal`
      --module <MODULES>
          Schema module to add to the base, such as `promises`. Repeat it for more modules. The output lists in `unconnected` the modules that create tables but add no SDK feature yet
      --secrets-dir <SECRETS_DIR>







      --organization <ORGANIZATION>
          Organization scope


      --output <OUTPUT>
          [default: name]

  -h, --help
          Print help
```

## `flektorctl schedule`

```text
Usage: flektorctl schedule [OPTIONS] <COMMAND>

Commands:
  create
  get
  receipt
  list
  update
  pause
  resume
  delete
  trigger
  backfill
  help      Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl schedule create`

```text
Usage: flektorctl schedule create [OPTIONS] --schedule-id <SCHEDULE_ID> --workflow-id <WORKFLOW_ID> --spec-file <SPEC_FILE>

Options:
      --schedule-id <SCHEDULE_ID>
      --workflow-id <WORKFLOW_ID>
      --workflow-version <WORKFLOW_VERSION>
      --workflow-version-tag <WORKFLOW_VERSION_TAG>
      --spec-file <SPEC_FILE>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>                  Organization scope
      --output <OUTPUT>                              [default: name]
  -h, --help                                         Print help

Examples:
  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version 1.0.0 --spec-file schedule.json --command-id schedule-create-1
  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-create-2
```

## `flektorctl schedule get`

```text
Usage: flektorctl schedule get [OPTIONS] <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl schedule get nightly --output json
```

## `flektorctl schedule receipt`

```text
Usage: flektorctl schedule receipt [OPTIONS] --command-id <COMMAND_ID> --kind <KIND> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --command-id <COMMAND_ID>
      --kind <KIND>                  [possible values: write, occurrences]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl schedule receipt nightly --command-id schedule-create-1 --kind write --output json
```

## `flektorctl schedule list`

```text
Usage: flektorctl schedule list [OPTIONS]

Options:
      --limit <LIMIT>                [default: 50]
      --cursor <CURSOR>
      --status <STATUS>              [possible values: active, paused, deleted]
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help

Examples:
  flektorctl schedule list --status active --limit 50 --output table
```

## `flektorctl schedule update`

```text
Usage: flektorctl schedule update [OPTIONS] --expected-revision <EXPECTED_REVISION> --workflow-id <WORKFLOW_ID> --spec-file <SPEC_FILE> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --workflow-id <WORKFLOW_ID>
      --workflow-version <WORKFLOW_VERSION>
      --workflow-version-tag <WORKFLOW_VERSION_TAG>
      --spec-file <SPEC_FILE>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>                  Organization scope
      --output <OUTPUT>                              [default: name]
  -h, --help                                         Print help

Examples:
  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version 1.0.1 --spec-file schedule.json --command-id schedule-update-1
  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-update-2
```

## `flektorctl schedule pause`

```text
Usage: flektorctl schedule pause [OPTIONS] --expected-revision <EXPECTED_REVISION> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl schedule pause nightly --expected-revision 4 --command-id schedule-pause-1
```

## `flektorctl schedule resume`

```text
Usage: flektorctl schedule resume [OPTIONS] --expected-revision <EXPECTED_REVISION> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --catch-up-count <CATCH_UP_COUNT>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl schedule resume nightly --expected-revision 5 --command-id schedule-resume-1
  flektorctl schedule resume nightly --expected-revision 5 --catch-up-count 10 --command-id schedule-resume-2
```

## `flektorctl schedule delete`

```text
Usage: flektorctl schedule delete [OPTIONS] --expected-revision <EXPECTED_REVISION> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl schedule delete nightly --expected-revision 5 --command-id schedule-delete-1
```

## `flektorctl schedule trigger`

```text
Usage: flektorctl schedule trigger [OPTIONS] --trigger-id <TRIGGER_ID> --expected-revision <EXPECTED_REVISION> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --trigger-id <TRIGGER_ID>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl schedule trigger nightly --trigger-id manual-1 --expected-revision 5 --command-id schedule-trigger-1
```

## `flektorctl schedule backfill`

```text
Usage: flektorctl schedule backfill [OPTIONS] --from <FROM> --to <TO> --expected-revision <EXPECTED_REVISION> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>

Options:
      --from <FROM>
      --to <TO>
      --max-occurrences <MAX_OCCURRENCES>      [default: 100]
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help

Examples:
  flektorctl schedule backfill nightly --from 2026-10-01T00:00:00Z --to 2026-10-08T00:00:00Z --max-occurrences 100 --expected-revision 5 --command-id schedule-backfill-1
```

## `flektorctl info`

```text
Usage: flektorctl info [OPTIONS]

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl run`

```text
Usage: flektorctl run [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --input <INPUT>
      --id <ID>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl list`

```text
Usage: flektorctl list [OPTIONS] <COMMAND>

Commands:
  executions
  help        Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl list executions`

```text
Usage: flektorctl list executions [OPTIONS]

Options:
      --limit <LIMIT>                [default: 50]
      --cursor <CURSOR>
      --workflow-id <WORKFLOW_ID>
      --status <STATUSES>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl get`

```text
Usage: flektorctl get [OPTIONS] <COMMAND>

Commands:
  info
  execution
  timeline
  receipt
  help       Print this message or the help of the given subcommand(s)

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl get info`

```text
Usage: flektorctl get info [OPTIONS]

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl get execution`

```text
Usage: flektorctl get execution [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl get timeline`

```text
Usage: flektorctl get timeline [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>

Options:
      --reverse
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl get receipt`

```text
Usage: flektorctl get receipt [OPTIONS] <EXECUTION_ID> <COMMAND_ID>

Arguments:
  <EXECUTION_ID>
  <COMMAND_ID>

Options:
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## `flektorctl control`

```text
Usage: flektorctl control [OPTIONS] --expected-revision <EXPECTED_REVISION> <EXECUTION_ID> <ACTION>

Arguments:
  <EXECUTION_ID>
  <ACTION>        [possible values: pause, resume, cancel, terminate]

Options:
      --reason <REASON>
      --expected-revision <EXPECTED_REVISION>
      --command-id <COMMAND_ID>
      --organization <ORGANIZATION>            Organization scope
      --output <OUTPUT>                        [default: name]
  -h, --help                                   Print help
```

## `flektorctl register`

```text
Usage: flektorctl register [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>

Options:
      --kind <KIND>                  [default: graph] [possible values: graph, code]
      --workflow-id <WORKFLOW_ID>
      --version <VERSION>
      --organization <ORGANIZATION>  Organization scope
      --output <OUTPUT>              [default: name]
  -h, --help                         Print help
```

## Machine-readable output

`--output json` returns a versioned object with `schemaVersion`, `command`, and `data`. Stream commands emit one versioned JSON object per line. `--output jsonpath=...` selects from the command data object.

## Exit codes

| Code | Meaning |
|---:|---|
| 0 | Command completed successfully. |
| 1 | Usage, argument, or local input error. |
| 2 | Authentication or authorization failed. |
| 3 | The requested resource was not found. |
| 4 | Conflict or stale expected revision. |
| 5 | A mutation result is uncertain. Query its receipt before repeating it. |
| 6 | The Host is unavailable or the failure is retryable. |
| 7 | Internal Host or CLI error. |
