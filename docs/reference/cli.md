# flektorctl

This file is generated from the Clap command model. Run `./scripts/sync_generated.sh --write --only cli` after changing the CLI.

The options shared by every command are listed once, under `flektorctl` below. Each command lists
only the options that it adds or describes differently; use `--help` for the complete output.

## `flektorctl`

```text
Run and operate Flektor workflows

Usage: flektorctl [OPTIONS] <COMMAND>

Commands:
  dev         Start a local Host for development
  workflow    Check, register, and compare workflow definitions
  execution   Start, inspect, and control executions
  schedule    Start executions at set times
  operator    Look up the operators that nodes can use
  context     Store the endpoints and credentials you work with
  doctor      Find out why commands cannot reach the Host
  info        Show the version and capabilities of the Host
  host        Administer a Host
  worker      Inspect connected workers
  queue       Inspect executions that wait to start
  storage     Prepare the database of a Host
  snapshot    Export and check execution snapshots
  plugin      Create, install, and run plugins
  components  Prepare and verify the components of a project
  completion  Print a script that completes commands in your shell
  help        Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version

Global options:
      --context <NAME>               Stored context to use [env: FLEKTOR_CONTEXT]
      --endpoint <URL>               Endpoint of the Host [env: FLEKTOR_ENDPOINT]
      --token <TOKEN>                Token for the Host; prefer --token-file [env: FLEKTOR_TOKEN]
      --token-file <FILE>            Read the token from a file
      --token-stdin                  Read the token from standard input
      --organization <ORGANIZATION>  Organization to work in [env: FLEKTOR_ORGANIZATION]
      --project <PROJECT>            Project to work in [env: FLEKTOR_PROJECT]
      --environment <ENVIRONMENT>    Environment to work in [env: FLEKTOR_ENVIRONMENT]
      --run-id <RUN_ID>              Run of the execution [env: FLEKTOR_RUN_ID]
      --data-dir <DIRECTORY>         Directory for local snapshots and plugins
      --config <FILE>                Configuration file with the stored contexts
      --output <FORMAT>              Output format: table, name, json, or jsonpath=EXPRESSION [default: table]
      --timeout <DURATION>           Longest time to wait for each answer, such as 30s or 5m
      --yes                          Approve a change without a question
      --quiet                        Hide notices and next steps
      --plain                        Print lines instead of redrawing them
      --ascii                        Use only ASCII symbols
      --no-color                     Do not use colors [env: NO_COLOR]

Start here:
  flektorctl dev                                 Start a local Host
  flektorctl workflow validate order.yaml        Check a definition
  flektorctl --context dev execution start order.yaml
  flektorctl doctor                              Find a connection problem
```

## `flektorctl dev`

```text
Start a local Host for development

Usage: flektorctl dev [OPTIONS]

Options:
      --grpc-bind <ADDRESS>  Address for gRPC clients and flektorctl [default: 127.0.0.1:50051]
      --http-bind <ADDRESS>  Address for HTTP clients [default: 127.0.0.1:3000]
      --watch <DIRECTORY>    Register the workflows of this directory, and again when they change
      --context-name <NAME>  Name of the context that other terminals use while this Host runs [default: dev]

Examples:
  flektorctl dev
  flektorctl dev --watch workflows
  flektorctl dev --grpc-bind 127.0.0.1:0 --http-bind 127.0.0.1:0 --context-name tests
```

## `flektorctl context`

```text
Store the endpoints and credentials you work with

Usage: flektorctl context [OPTIONS] <COMMAND>

Commands:
  current  Show the context that commands use by default
  list     List every context
  show     Show one context, without its tokens
  use      Make a context the default
  set      Create a context, or change only the fields given
  delete   Delete a context and its stored tokens
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl context current`

```text
Show the context that commands use by default

Usage: flektorctl context current [OPTIONS]
```

## `flektorctl context list`

```text
List every context

Usage: flektorctl context list [OPTIONS]
```

## `flektorctl context show`

```text
Show one context, without its tokens

Usage: flektorctl context show [OPTIONS] [NAME]

Arguments:
  [NAME]  Context name; the current one when omitted
```

## `flektorctl context use`

```text
Make a context the default

Usage: flektorctl context use [OPTIONS] <NAME>

Arguments:
  <NAME>  Context name

Examples:
  flektorctl context use production
```

## `flektorctl context set`

```text
Create a context, or change only the fields given

Usage: flektorctl context set [OPTIONS] <NAME>

Arguments:
  <NAME>  Context name

Options:
      --type <KIND>              Kind of Host, required for a new context: grpc for a running one, local for a temporary one [possible values: local, grpc]
      --unset <FIELD>            Remove a stored field; repeat it for more fields [possible values: endpoint, token, admin-endpoint, admin-token, data-dir, organization, project, environment, run-id]
      --admin-endpoint <URL>     Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>      Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>  Read the administration token from a file

Examples:
  flektorctl context set production --type grpc --endpoint https://host.example --organization acme --token-file token.txt
  flektorctl context set production --project billing
  flektorctl context set production --unset project
```

## `flektorctl context delete`

```text
Delete a context and its stored tokens

Usage: flektorctl context delete [OPTIONS] <NAME>

Arguments:
  <NAME>  Context name
```

## `flektorctl doctor`

```text
Find out why commands cannot reach the Host

Usage: flektorctl doctor [OPTIONS]
```

## `flektorctl completion`

```text
Print a script that completes commands in your shell

Usage: flektorctl completion [OPTIONS] <SHELL>

Arguments:
  <SHELL>  Shell to write the script for [possible values: bash, elvish, fish, powershell, zsh]

Examples:
  flektorctl completion bash > ~/.local/share/bash-completion/completions/flektorctl
  flektorctl completion powershell | Out-String | Invoke-Expression
```

## `flektorctl operator`

```text
Look up the operators that nodes can use

Usage: flektorctl operator [OPTIONS] <COMMAND>

Commands:
  list     List the operators that workflow nodes can use
  explain  Show the fields, limits, and examples of one operator
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl operator list`

```text
List the operators that workflow nodes can use

Usage: flektorctl operator list [OPTIONS]

Options:
      --search <TEXT>  Show only operators whose name or summary contains this text

Examples:
  flektorctl operator list
  flektorctl operator list --search http
```

## `flektorctl operator explain`

```text
Show the fields, limits, and examples of one operator

Usage: flektorctl operator explain [OPTIONS] <NAME>

Arguments:
  <NAME>  Operator name, as in the operation field of a node

Examples:
  flektorctl operator explain FLEKTOR.DATA_PLANE:LOAD
```

## `flektorctl workflow`

```text
Check, register, and compare workflow definitions

Usage: flektorctl workflow [OPTIONS] <COMMAND>

Commands:
  validate                       Check a definition without running it
  validate-decision-table-asset  Check that a decision table covers its inputs
  register                       Store a workflow version on the Host
  digest                         Print the canonical digest of a definition
  explain                        Show the nodes of a definition and how they depend on each other
  diff                           Compare two definitions
  check-replay                   Check whether a recorded execution can continue on another definition
  tag                            Point a tag at a workflow version
  disable                        Stop new executions of a version
  enable                         Allow new executions of a version again
  versions                       List the registered versions of a workflow
  help                           Print this message or the help of the given subcommand(s)
```

## `flektorctl workflow validate`

```text
Check a definition without running it

Usage: flektorctl workflow validate [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>  JSON or YAML workflow definition

Options:
      --remote         Validate on the Host, with its operators and policies
      --level <LEVEL>  How deep the local validation goes [default: structural] [possible values: structural, catalog, semantic]
      --allow <CODE>   Warning code to ignore; repeat it for more codes

Examples:
  flektorctl workflow validate order.yaml
  flektorctl workflow validate order.json --level semantic
  flektorctl --context production workflow validate order.json --remote
```

## `flektorctl workflow validate-decision-table-asset`

```text
Check that a decision table covers its inputs

Usage: flektorctl workflow validate-decision-table-asset [OPTIONS] <ASSET_FILE>

Arguments:
  <ASSET_FILE>  JSON decision table
```

## `flektorctl workflow register`

```text
Store a workflow version on the Host

Usage: flektorctl workflow register [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>  JSON or YAML workflow definition

Options:
      --kind <KIND>                Kind of definition [default: graph] [possible values: graph, code]
      --workflow-id <WORKFLOW_ID>  Workflow identifier [default: the one in the definition]
      --version <VERSION>          Workflow version [default: the one in the definition, or 1.0.0]

Examples:
  flektorctl --context dev workflow register order.yaml
```

## `flektorctl workflow digest`

```text
Print the canonical digest of a definition

Usage: flektorctl workflow digest [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>  JSON or YAML workflow definition
```

## `flektorctl workflow explain`

```text
Show the nodes of a definition and how they depend on each other

Usage: flektorctl workflow explain [OPTIONS] <DEFINITION_FILE>

Arguments:
  <DEFINITION_FILE>  JSON or YAML workflow definition

Options:
      --format <FORMAT>  Format of the explanation [default: name] [possible values: name, json, mermaid]

Examples:
  flektorctl workflow explain order.yaml
  flektorctl workflow explain order.yaml --format mermaid
```

## `flektorctl workflow diff`

```text
Compare two definitions

Usage: flektorctl workflow diff [OPTIONS] <BASE_DEFINITION_FILE> <TARGET_DEFINITION_FILE>

Arguments:
  <BASE_DEFINITION_FILE>    JSON or YAML definition to compare from
  <TARGET_DEFINITION_FILE>  JSON or YAML definition to compare to

Options:
      --include-values  Show the changed values, which can be sensitive
```

## `flektorctl workflow check-replay`

```text
Check whether a recorded execution can continue on another definition

Usage: flektorctl workflow check-replay [OPTIONS] --replay <REPLAY> --target <TARGET> --target-version <TARGET_VERSION>

Options:
      --replay <REPLAY>                  Replay file from execution export-replay
      --target <TARGET>                  JSON or YAML definition to check against
      --target-version <TARGET_VERSION>  Version of the target definition
```

## `flektorctl workflow tag`

```text
Point a tag at a workflow version

Usage: flektorctl workflow tag [OPTIONS] --to <VERSION> --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <TAG>

Arguments:
  <WORKFLOW_ID>  Workflow identifier
  <TAG>          Tag to move

Options:
      --to <VERSION>
          Version the tag points to
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl workflow disable`

```text
Stop new executions of a version

Usage: flektorctl workflow disable [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <VERSION>

Arguments:
  <WORKFLOW_ID>  Workflow identifier
  <VERSION>      Version to change

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl workflow enable`

```text
Allow new executions of a version again

Usage: flektorctl workflow enable [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <WORKFLOW_ID> <VERSION>

Arguments:
  <WORKFLOW_ID>  Workflow identifier
  <VERSION>      Version to change

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl workflow versions`

```text
List the registered versions of a workflow

Usage: flektorctl workflow versions [OPTIONS] <WORKFLOW_ID>

Arguments:
  <WORKFLOW_ID>  Workflow identifier

Options:
      --admin-endpoint <URL>     Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>      Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>  Read the administration token from a file
      --all                      Read every page
      --after <VERSION>          Continue after this version
      --limit <LIMIT>            Maximum number of versions in one page [default: 50]
```

## `flektorctl snapshot`

```text
Export and check execution snapshots

Usage: flektorctl snapshot [OPTIONS] <COMMAND>

Commands:
  export  Export the history of an execution
  verify  Check a snapshot or an exported history
  import  Copy a snapshot into the local data directory
  help    Print this message or the help of the given subcommand(s)
```

## `flektorctl snapshot export`

```text
Export the history of an execution

Usage: flektorctl snapshot export [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --out <OUT>  File to write [default: standard output]
```

## `flektorctl snapshot verify`

```text
Check a snapshot or an exported history

Usage: flektorctl snapshot verify [OPTIONS] <PATH>

Arguments:
  <PATH>  File to check
```

## `flektorctl snapshot import`

```text
Copy a snapshot into the local data directory

Usage: flektorctl snapshot import [OPTIONS] <PATH>

Arguments:
  <PATH>  Snapshot file

Options:
      --policy <POLICY>  What to do when the snapshot already exists [default: skip-existing] [possible values: skip-existing, overwrite-if-newer]
```

## `flektorctl plugin`

```text
Create, install, and run plugins

Usage: flektorctl plugin [OPTIONS] <COMMAND>

Commands:
  list      List the installed plugins
  inspect   Show the identity and permissions of a package
  install   Install a package after you accept its permissions
  run       Run one operator of a package
  init      Create a connector project in a new directory
  test      Run the project fixtures against the built executable
  validate  Check the identity, descriptors, and permissions of the built executable
  package   Write a local, unsigned package archive
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl plugin list`

```text
List the installed plugins

Usage: flektorctl plugin list [OPTIONS]

Options:
      --root <ROOT>  Directory with the installed plugins [default: the one of the local context]
```

## `flektorctl plugin inspect`

```text
Show the identity and permissions of a package

Usage: flektorctl plugin inspect [OPTIONS] <PACKAGE_PATH>

Arguments:
  <PACKAGE_PATH>  Installed package directory, or its manifest.json
```

## `flektorctl plugin install`

```text
Install a package after you accept its permissions

Usage: flektorctl plugin install [OPTIONS] <ARCHIVE>

Arguments:
  <ARCHIVE>  Package archive

Options:
      --root <ROOT>
          Directory to install into [default: the one of the local context]
      --accept-permissions-hash <SHA256>
          Accept the permissions with this hash, for scripts
      --trust-root-key <HEX>
          Trusted Ed25519 key of the registry index beside the archive
  -h, --help
          Print help

Examples:
  flektorctl plugin install example-0.1.0.tar.zst
  flektorctl plugin install example-0.1.0.tar.zst --accept-permissions-hash <SHA256>
```

## `flektorctl plugin run`

```text
Run one operator of a package

Usage: flektorctl plugin run [OPTIONS] <PACKAGE_PATH>

Arguments:
  <PACKAGE_PATH>  Installed package directory

Options:
      --operator <OPERATOR>  Operator to run [default: the only one in the package]
      --input <JSON>         Input as JSON

Examples:
  flektorctl plugin run ./example --operator EXAMPLE.PLUGIN:RUN --input '{"id": 7}'
```

## `flektorctl plugin init`

```text
Create a connector project in a new directory

Usage: flektorctl plugin init [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Directory to create. It must not exist or must be empty

Options:
      --package-id <PACKAGE_ID>  Package identity in lowercase letters, digits, and hyphens [default: the directory name]
      --sdk-source <CHECKOUT>    Flektor source checkout that supplies packages that are not in a registry
```

## `flektorctl plugin test`

```text
Run the project fixtures against the built executable

Usage: flektorctl plugin test [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>  Built executable [default: the release build in the project target directory]
```

## `flektorctl plugin validate`

```text
Check the identity, descriptors, and permissions of the built executable

Usage: flektorctl plugin validate [OPTIONS] <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>  Built executable [default: the release build in the project target directory]
```

## `flektorctl plugin package`

```text
Write a local, unsigned package archive

Usage: flektorctl plugin package [OPTIONS] --out <DIRECTORY> <DIRECTORY>

Arguments:
  <DIRECTORY>  Project directory that contains flektor-plugin.json

Options:
      --executable <EXECUTABLE>  Built executable [default: the release build in the project target directory]
      --out <DIRECTORY>          Directory for the archive
```

## `flektorctl components`

```text
Prepare and verify the components of a project

Usage: flektorctl components [OPTIONS] <COMMAND>

Commands:
  prepare  Download, check, and lock the components of a project
  verify   Check the prepared components against the lock file
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl components prepare`

```text
Download, check, and lock the components of a project

Usage: flektorctl components prepare [OPTIONS] --project-file <PROJECT_FILE> --target <TARGETS> --bundle <BUNDLE>

Options:
      --project-file <PROJECT_FILE>    Project file with the component requirements
      --target <TARGETS>               Target triple to prepare; repeat it for more
      --bundle <BUNDLE>                Directory for the prepared bundle
      --cache <CACHE>                  Directory for downloaded components
      --lock <LOCK>                    Lock file
      --consent-store <CONSENT_STORE>  Directory with the accepted permissions
      --update                         Resolve the newest allowed versions again
      --offline                        Use only local sources
      --accept-grants-hash <SHA256>    Accept the permissions with this hash; repeat it for more
```

## `flektorctl components verify`

```text
Check the prepared components against the lock file

Usage: flektorctl components verify [OPTIONS] --project-file <PROJECT_FILE> --lock <LOCK> --cache <CACHE>

Options:
      --project-file <PROJECT_FILE>    Project file with the component requirements
      --lock <LOCK>                    Lock file
      --cache <CACHE>                  Directory for downloaded components
      --consent-store <CONSENT_STORE>  Directory with the accepted permissions
```

## `flektorctl execution`

```text
Start, inspect, and control executions

Usage: flektorctl execution [OPTIONS] <COMMAND>

Run:
  start           Start an execution and wait for its result
  wait            Wait for the end of an execution and print its result
  watch           Watch an execution until it ends

Inspect:
  list            List executions, newest first
  count           Count executions
  get             Show one execution
  explain         Explain why an execution failed or is waiting
  trace           Show the nodes of an execution, with attempts and durations
  timeline        Show what happened in an execution, in order
  journal         Read the timeline page by page
  tasks           Show the human tasks of an execution

Control:
  pause           Stop starting new nodes
  resume          Continue a paused execution
  cancel          Ask the execution to stop and to compensate its work
  terminate       Stop the execution at once, without compensation
  signal          Wake a node that waits for a signal
  publish-event   Publish an event for the executions that wait for it
  pending         Hold or release the gates of an execution that has not started

Recover:
  retry           Run a failed node again, and the nodes after it
  reset           Return an execution to an earlier point of its history
  restart-as-new  Start a new execution from the state of another one
  migrate         Move an execution to another workflow version
  repin           Move an execution to the current worker build
  batch           Apply one action to many executions
  receipt         Show the recorded result of a command

Debug:
  breakpoint      Continue from a breakpoint
  capture         Turn the recording of node outputs on or off
  node-test       Run one node of a draft on its own
  export-replay   Export the history of an execution to check or replay it
```

## `flektorctl execution start`

```text
Start an execution and wait for its result

Usage: flektorctl execution start [OPTIONS] [DEFINITION_FILE]

Arguments:
  [DEFINITION_FILE]  JSON or YAML workflow definition

Options:
      --workflow <WORKFLOW_ID>  Registered workflow to start instead of a file
      --version <VERSION>       Version of the registered workflow
      --tag <TAG>               Tag of the registered workflow
      --input <JSON>            Input as JSON
      --input-file <FILE>       File with the input as JSON; - reads standard input
      --id <ID>                 Identifier of the new execution [default: generated]
      --detach                  Print the identifier and do not wait for the result

Examples:
  flektorctl execution start order.yaml --input '{"id": 7}'
  flektorctl --context dev execution start --workflow orders --tag stable --detach
  cat input.json | flektorctl execution start order.yaml --input-file -
```

## `flektorctl execution wait`

```text
Wait for the end of an execution and print its result

Usage: flektorctl execution wait [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Examples:
  flektorctl execution wait exec-123
  flektorctl --timeout 5m execution wait @latest
```

## `flektorctl execution list`

```text
List executions, newest first

Usage: flektorctl execution list [OPTIONS]

Options:
      --all                         Read every page
      --limit <LIMIT>               Maximum number of executions in one page [default: 50]
      --cursor <CURSOR>             Continue from a cursor returned earlier
      --workflow-id <WORKFLOW_IDS>  Show only this workflow; repeat it for more
      --status <STATUSES>           Show only this status; repeat it for more
      --trace-id <TRACE_ID>         Show only the executions of this trace

Examples:
  flektorctl execution list --workflow-id invoices --status FAILED
  flektorctl execution list --trace-id 4bf92f3577b34da6a3ce929d0e0e4736
  flektorctl execution list --all --output json
```

## `flektorctl execution count`

```text
Count executions

Usage: flektorctl execution count [OPTIONS]

Options:
      --workflow-id <WORKFLOW_IDS>
          Count only this workflow; repeat it for more
      --pinned-version <PINNED_WORKFLOW_VERSIONS>
          Count only executions of this version; repeat it for more
      --pinned-build-id <PINNED_BUILD_IDS>
          Count only executions on this worker build; repeat it for more
      --status <STATUSES>
          Count only this status; repeat it for more
  -h, --help
          Print help

Examples:
  flektorctl execution count --workflow-id invoices --status FAILED --output json
```

## `flektorctl execution get`

```text
Show one execution

Usage: flektorctl execution get [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest
```

## `flektorctl execution trace`

```text
Show the nodes of an execution, with attempts and durations

Usage: flektorctl execution trace [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Examples:
  flektorctl execution trace exec-123 --output json
```

## `flektorctl execution explain`

```text
Explain why an execution failed or is waiting

Usage: flektorctl execution explain [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --node <NODE>  Explain only this node

Examples:
  flektorctl execution explain exec-123
  flektorctl execution explain @latest --node confirm
```

## `flektorctl execution capture`

```text
Turn the recording of node outputs on or off

Usage: flektorctl execution capture [OPTIONS] --outputs <OUTPUTS> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --outputs <OUTPUTS>             Whether the Host records node outputs [possible values: on, off]
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl execution capture exec-123 --outputs on --expected-revision 17
```

## `flektorctl execution timeline`

```text
Show what happened in an execution, in order

Usage: flektorctl execution timeline [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --reverse  Show the newest entries first
      --follow   Keep printing new entries until the execution ends
```

## `flektorctl execution journal`

```text
Read the timeline page by page

Usage: flektorctl execution journal [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --limit <LIMIT>    Maximum number of entries in one page [default: 256]
      --cursor <CURSOR>  Continue from a cursor returned earlier
      --reverse          Read the newest entries first

Examples:
  flektorctl execution journal exec-123 --limit 100 --output json
```

## `flektorctl execution watch`

```text
Watch an execution until it ends

Usage: flektorctl execution watch [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --after-cursor <AFTER_CURSOR>  Print only the events after this cursor [default: 0]
      --compact                      Show only the active and failed nodes

Examples:
  flektorctl execution watch exec-123
  flektorctl execution watch @latest --compact
  flektorctl execution watch exec-123 --output json
```

## `flektorctl execution pause`

```text
Stop starting new nodes

Usage: flektorctl execution pause [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution resume`

```text
Continue a paused execution

Usage: flektorctl execution resume [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution cancel`

```text
Ask the execution to stop and to compensate its work

Usage: flektorctl execution cancel [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution terminate`

```text
Stop the execution at once, without compensation

Usage: flektorctl execution terminate [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution retry`

```text
Run a failed node again, and the nodes after it

Usage: flektorctl execution retry [OPTIONS] --node <NODE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --node <NODE>                   Node to run again
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl execution retry exec-123 --node charge --expected-revision 12 --command-id retry-001
```

## `flektorctl execution migrate`

```text
Move an execution to another workflow version

Usage: flektorctl execution migrate [OPTIONS] <COMMAND>

Commands:
  plan     Check a migration and get its digest
  apply    Apply a migration that was planned
  receipt  Show the recorded result of a migration
  help     Print this message or the help of the given subcommand(s)

Examples:
  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0
  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001 --yes
```

## `flektorctl execution migrate plan`

```text
Check a migration and get its digest

Usage: flektorctl execution migrate plan [OPTIONS] --execution-id <EXECUTION_ID> --target-version <TARGET_VERSION>

Options:
      --execution-id <EXECUTION_ID>
          Execution identifier, or @latest
      --target-version <TARGET_VERSION>
          Workflow version to migrate to
      --transform-digest <TRANSFORM_DIGEST>
          Digest of the state transform, when the migration needs one
  -h, --help
          Print help

Examples:
  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0
```

## `flektorctl execution migrate apply`

```text
Apply a migration that was planned

Usage: flektorctl execution migrate apply [OPTIONS] --execution-id <EXECUTION_ID> --plan-digest <PLAN_DIGEST> --plan-expires-at <PLAN_EXPIRES_AT> --target-version <TARGET_VERSION>

Options:
      --execution-id <EXECUTION_ID>
          Execution identifier, or @latest
      --plan-digest <PLAN_DIGEST>
          Digest from the plan
      --plan-expires-at <PLAN_EXPIRES_AT>
          Expiry time from the plan
      --target-version <TARGET_VERSION>
          Workflow version to migrate to
      --transform-digest <TRANSFORM_DIGEST>
          Digest of the state transform, when the migration needs one
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help

Examples:
  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001 --yes
```

## `flektorctl execution migrate receipt`

```text
Show the recorded result of a migration

Usage: flektorctl execution migrate receipt [OPTIONS]

Options:
      --migration-id <MIGRATION_ID>  Migration identifier
      --execution-id <EXECUTION_ID>  Execution identifier, or @latest; needs --command-id
      --command-id <COMMAND_ID>      Identifier of the command that applied the migration

Examples:
  flektorctl execution migrate receipt --migration-id migration-001
  flektorctl execution migrate receipt --execution-id exec-123 --command-id migration-001
```

## `flektorctl execution repin`

```text
Move an execution to the current worker build

Usage: flektorctl execution repin [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl execution repin exec-123 --expected-revision 41 --command-id repin-001
```

## `flektorctl execution batch`

```text
Apply one action to many executions

Usage: flektorctl execution batch [OPTIONS] <COMMAND>

Commands:
  preview  Select executions and show what the action would change
  apply    Apply the action to the executions of a preview
  status   Show the progress of a batch
  pause    Pause a batch
  resume   Continue a paused batch
  cancel   Stop a batch; finished items stay as they are
  help     Print this message or the help of the given subcommand(s)

Examples:
  flektorctl execution batch preview --action rerun-from-failed-node --failed-node charge
  flektorctl execution batch preview --action migrate --target-version 2.0.0 --workflow-id invoices --pinned-version 1.0.0
  flektorctl execution batch apply --preview-id preview-123 --preview-digest sha256:... --command-id batch-001 --yes
  flektorctl execution batch status --command-id batch-001
```

## `flektorctl execution batch preview`

```text
Select executions and show what the action would change

Usage: flektorctl execution batch preview [OPTIONS] --action <ACTION>

Options:
      --action <ACTION>
          Action to apply [possible values: rerun-from-failed-node, restart-as-new, migrate, cancel, terminate]
      --target-version <TARGET_VERSION>
          Workflow version to migrate to, with --action migrate
      --reason <REASON>
          Why, with --action cancel or terminate
      --workflow-id <WORKFLOW_ID>
          Select only this workflow
      --pinned-version <PINNED_VERSION>
          Select only executions of this version
      --pinned-build-id <PINNED_BUILD_ID>
          Select only executions on this worker build
      --status <STATUSES>
          Select only this status; repeat it for more
      --error-code <ERROR_CODES>
          Select only this error code; repeat it for more
      --error-class <ERROR_CLASSES>
          Select only this error class; repeat it for more
      --failed-node <FAILED_NODE>
          Select only executions that failed at this node
      --finished-after <FINISHED_AFTER>
          Select only executions that finished after this time, in RFC 3339
      --finished-before <FINISHED_BEFORE>
          Select only executions that finished before this time, in RFC 3339
      --limit <LIMIT>
          Maximum number of executions to show [default: 50]
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl execution batch apply`

```text
Apply the action to the executions of a preview

Usage: flektorctl execution batch apply [OPTIONS] --preview-id <PREVIEW_ID> --preview-digest <PREVIEW_DIGEST>

Options:
      --preview-id <PREVIEW_ID>
          Identifier from the preview
      --preview-digest <PREVIEW_DIGEST>
          Digest from the preview
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl execution batch status`

```text
Show the progress of a batch

Usage: flektorctl execution batch status [OPTIONS]

Options:
      --batch-id <BATCH_ID>      Batch identifier
      --command-id <COMMAND_ID>  Identifier of the command that applied the batch
      --cursor <CURSOR>          Continue from a cursor returned earlier
      --limit <LIMIT>            Maximum number of items in one page [default: 50]
```

## `flektorctl execution batch pause`

```text
Pause a batch

Usage: flektorctl execution batch pause [OPTIONS] <BATCH_ID>

Arguments:
  <BATCH_ID>  Batch identifier

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution batch resume`

```text
Continue a paused batch

Usage: flektorctl execution batch resume [OPTIONS] <BATCH_ID>

Arguments:
  <BATCH_ID>  Batch identifier

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution batch cancel`

```text
Stop a batch; finished items stay as they are

Usage: flektorctl execution batch cancel [OPTIONS] <BATCH_ID>

Arguments:
  <BATCH_ID>  Batch identifier

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution breakpoint`

```text
Continue from a breakpoint

Usage: flektorctl execution breakpoint [OPTIONS] <COMMAND>

Commands:
  resume  Continue an execution that stopped at a breakpoint
  help    Print this message or the help of the given subcommand(s)
```

## `flektorctl execution breakpoint resume`

```text
Continue an execution that stopped at a breakpoint

Usage: flektorctl execution breakpoint resume [OPTIONS] --node <NODE> --mode <MODE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --node <NODE>                   Node with the breakpoint
      --mode <MODE>                   Continue only this node, or everything that waits before it [possible values: node, prefix]
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution reset`

```text
Return an execution to an earlier point of its history

Usage: flektorctl execution reset [OPTIONS] --up-to-sequence <UP_TO_SEQUENCE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --up-to-sequence <UP_TO_SEQUENCE>
          Last history entry to keep
      --dry-run
          Show what the reset would change, and get its digest
      --preview-digest <PREVIEW_DIGEST>
          Digest from the dry run
      --preview-expires-at <PREVIEW_EXPIRES_AT>
          Expiry time from the dry run
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --reason <REASON>
          Why the change is made; recorded with the command
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help

Examples:
  flektorctl execution reset exec-123 --up-to-sequence 40 --dry-run
  flektorctl execution reset exec-123 --up-to-sequence 40 --preview-digest sha256:... --preview-expires-at 2026-10-24T12:00:00Z --expected-revision 12 --yes
```

## `flektorctl execution restart-as-new`

```text
Start a new execution from the state of another one

Usage: flektorctl execution restart-as-new [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --dry-run
          Show what the new execution would reuse
      --up-to-sequence <UP_TO_SEQUENCE>
          Last history entry to consider, with --dry-run
      --target-definition <FILE>
          JSON or YAML definition of the new execution [default: the same one]
      --target-version <TARGET_VERSION>
          Workflow version of the new execution [default: the same one]
      --state-key <STATE_KEY>
          State key to copy; repeat it for more
      --invocation-output <INVOCATION_OUTPUT>
          Node output to copy; repeat it for more
      --promise-view <PROMISE_VIEW>
          Promise result to copy; repeat it for more
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --reason <REASON>
          Why the change is made; recorded with the command
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl execution signal`

```text
Wake a node that waits for a signal

Usage: flektorctl execution signal [OPTIONS] --node <NODE> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --node <NODE>                   Node that waits
      --payload <JSON>                Data for the node, as JSON [default: {}]
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --reason <REASON>               Why the change is made; recorded with the command
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]
```

## `flektorctl execution publish-event`

```text
Publish an event for the executions that wait for it

Usage: flektorctl execution publish-event [OPTIONS] --event-name <EVENT_NAME> --correlation-key <CORRELATION_KEY>

Options:
      --event-id <EVENT_ID>
          Identifier that makes a repeated event safe [default: generated]
      --event-name <EVENT_NAME>
          Name of the event
      --correlation-key <CORRELATION_KEY>
          Key that selects the waiting executions
      --payload <JSON>
          Data of the event, as JSON [default: {}]
      --occurred-at <OCCURRED_AT>
          When it happened, in RFC 3339 [default: now]
  -h, --help
          Print help

Examples:
  flektorctl execution publish-event --event-name payment.confirmed --correlation-key order-7 --payload '{"ok": true}'
```

## `flektorctl execution receipt`

```text
Show the recorded result of a command

Usage: flektorctl execution receipt [OPTIONS] <EXECUTION_ID> <COMMAND_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest
  <COMMAND_ID>    Identifier of the command to look up
```

## `flektorctl execution pending`

```text
Hold or release the gates of an execution that has not started

Usage: flektorctl execution pending [OPTIONS] <COMMAND>

Commands:
  status   Show the gates of an execution
  hold     Keep an execution from starting
  release  Let a held execution start
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl execution pending status`

```text
Show the gates of an execution

Usage: flektorctl execution pending status [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest
```

## `flektorctl execution pending hold`

```text
Keep an execution from starting

Usage: flektorctl execution pending hold [OPTIONS] --gate-id <GATE_ID> --reason <REASON> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --gate-id <GATE_ID>
          Gate to hold
      --reason <REASON>
          Why the execution must wait
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --idempotency-key <IDEMPOTENCY_KEY>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl execution pending release`

```text
Let a held execution start

Usage: flektorctl execution pending release [OPTIONS] --gate-id <GATE_ID> <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --gate-id <GATE_ID>
          Gate to release
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --idempotency-key <IDEMPOTENCY_KEY>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl execution node-test`

```text
Run one node of a draft on its own

Usage: flektorctl execution node-test [OPTIONS] --draft-id <DRAFT_ID> --node-id <NODE_ID> --expected-revision <EXPECTED_REVISION>

Options:
      --draft-id <DRAFT_ID>
          Draft that contains the node
      --node-id <NODE_ID>
          Node to run
      --event <JSON>
          Event that the node receives, as JSON [default: {}]
      --node-context <JSON>
          Context that the node receives, as JSON [default: {}]
      --config-override <JSON>
          Configuration that replaces the one of the node, as JSON [default: {}]
      --variables <JSON>
          Workflow variables, as JSON [default: {}]
      --upstream-outputs <JSON>
          Outputs of the earlier nodes, as JSON [default: {}]
      --timeout-ms <TIMEOUT_MS>
          Maximum time for the node, in milliseconds [default: 30000]
      --use-node-policy
          Apply the retry and timeout policy of the node
      --expected-revision <EXPECTED_REVISION>
          Revision of the draft to test
  -h, --help
          Print help
```

## `flektorctl execution export-replay`

```text
Export the history of an execution to check or replay it

Usage: flektorctl execution export-replay [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier, or @latest

Options:
      --out <OUT>  File to write [default: standard output]
```

## `flektorctl host`

```text
Administer a Host

Usage: flektorctl host [OPTIONS] <COMMAND>

Commands:
  status        Show the Host state and its revisions
  pause         Stop admitting new work
  resume        Admit new work again
  drain         Finish active work before a shutdown
  usage         Show the usage of one organization
  organization  Manage organizations
  quota         Manage organization quotas
  token         Manage accepted tokens and worker sessions
  egress        Manage outbound network policies
  operators     Manage the operators an organization can use
  config        Manage the runtime configuration
  ingress       Manage inbound events
  deployment    Manage worker deployments and rollouts
  receipt       Show the recorded result of an administrative command
  help          Print this message or the help of the given subcommand(s)
```

## `flektorctl host status`

```text
Show the Host state and its revisions

Usage: flektorctl host status [OPTIONS]

Options:
      --admin-endpoint <URL>     Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>      Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>  Read the administration token from a file

Examples:
  flektorctl host status --admin-endpoint https://host.example
```

## `flektorctl host pause`

```text
Stop admitting new work

Usage: flektorctl host pause [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help

Examples:
  flektorctl host pause --admin-endpoint https://host.example --expected-revision 7 --reason maintenance
```

## `flektorctl host resume`

```text
Admit new work again

Usage: flektorctl host resume [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help

Examples:
  flektorctl host resume --admin-endpoint https://host.example --expected-revision 8 --reason recovered
```

## `flektorctl host drain`

```text
Finish active work before a shutdown

Usage: flektorctl host drain [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
      --deadline-ms <DEADLINE_MS>
          How long the Host waits for active work, in milliseconds [default: 30000]
  -h, --help
          Print help

Examples:
  flektorctl host drain --admin-endpoint https://host.example --expected-revision 8 --reason maintenance --deadline-ms 30000
```

## `flektorctl host usage`

```text
Show the usage of one organization

Usage: flektorctl host usage [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applies to
      --window <WINDOW>              Period to report [default: 24h] [possible values: 1h, 24h, 7d, 30d]

Examples:
  flektorctl host usage --organization acme --window 24h --admin-endpoint https://host.example
```

## `flektorctl host receipt`

```text
Show the recorded result of an administrative command

Usage: flektorctl host receipt [OPTIONS] <COMMAND_ID>

Arguments:
  <COMMAND_ID>  Identifier of the command to look up

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applied to, if any

Examples:
  flektorctl host receipt command-001 --admin-endpoint https://host.example
```

## `flektorctl host organization`

```text
Manage organizations

Usage: flektorctl host organization [OPTIONS] <COMMAND>

Commands:
  offboard  Remove an organization from the Host
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl host organization offboard`

```text
Remove an organization from the Host

Usage: flektorctl host organization offboard [OPTIONS] <COMMAND>

Commands:
  preview  Show what offboarding would change
  apply    Offboard the organization as previewed
  receipt  Show the recorded result of an offboarding
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl host organization offboard preview`

```text
Show what offboarding would change

Usage: flektorctl host organization offboard preview [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applies to
      --running <RUNNING>            What to do with executions that are still running [default: cancel] [possible values: cancel, wait]
      --archive <ARCHIVE>            What to do with the stored data [default: export] [possible values: export, purge]
```

## `flektorctl host organization offboard apply`

```text
Offboard the organization as previewed

Usage: flektorctl host organization offboard apply [OPTIONS] --organization <ORGANIZATION> --preview-id <PREVIEW_ID> --preview-digest <PREVIEW_DIGEST> --reason <REASON>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --confirm <ORGANIZATION>
          Confirm by repeating the organization, for scripts
      --organization <ORGANIZATION>
          Organization the command applies to
      --preview-id <PREVIEW_ID>
          Identifier from the preview
      --preview-digest <PREVIEW_DIGEST>
          Digest from the preview
      --running <RUNNING>
          What to do with executions that are still running [default: cancel] [possible values: cancel, wait]
      --archive <ARCHIVE>
          What to do with the stored data [default: export] [possible values: export, purge]
      --wait-timeout-ms <WAIT_TIMEOUT_MS>
          How long to wait for running executions, with --running wait
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host organization offboard receipt`

```text
Show the recorded result of an offboarding

Usage: flektorctl host organization offboard receipt [OPTIONS] --organization <ORGANIZATION> <PREVIEW_ID>

Arguments:
  <PREVIEW_ID>  Identifier from the preview

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applies to
```

## `flektorctl host quota`

```text
Manage organization quotas

Usage: flektorctl host quota [OPTIONS] <COMMAND>

Commands:
  set   Set the limits of one organization
  help  Print this message or the help of the given subcommand(s)
```

## `flektorctl host quota set`

```text
Set the limits of one organization

Usage: flektorctl host quota set [OPTIONS] --organization <ORGANIZATION> --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --organization <ORGANIZATION>
          Organization the command applies to
      --max-concurrent-executions <MAX_CONCURRENT_EXECUTIONS>
          Executions that can run at the same time
      --max-starts-per-minute <MAX_STARTS_PER_MINUTE>
          Executions that can start in one minute
      --max-concurrent-activations <MAX_CONCURRENT_ACTIVATIONS>
          Nodes that can run at the same time
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host token`

```text
Manage accepted tokens and worker sessions

Usage: flektorctl host token [OPTIONS] <COMMAND>

Commands:
  set-accepted    Rotate the tokens a Host accepts
  revoke-session  Revoke one worker session
  help            Print this message or the help of the given subcommand(s)
```

## `flektorctl host token set-accepted`

```text
Rotate the tokens a Host accepts

Usage: flektorctl host token set-accepted [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --credential-scope <CREDENTIAL_SCOPE>
          Which credential to rotate [default: admin] [possible values: admin, engine]
      --current-token-env <CURRENT_TOKEN_ENV>
          Environment variable that holds the current token
      --next-token-env <NEXT_TOKEN_ENV>
          Environment variable that holds the next token
      --next-token-not-after <NEXT_TOKEN_NOT_AFTER>
          When the next token stops being accepted, in RFC 3339
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host token revoke-session`

```text
Revoke one worker session

Usage: flektorctl host token revoke-session [OPTIONS] --worker-id <WORKER_ID> --session-id <SESSION_ID> --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --worker-id <WORKER_ID>
          Worker that owns the session
      --session-id <SESSION_ID>
          Session to revoke
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host egress`

```text
Manage outbound network policies

Usage: flektorctl host egress [OPTIONS] <COMMAND>

Commands:
  apply  Replace an outbound network policy
  get    Show the policy of one organization
  help   Print this message or the help of the given subcommand(s)
```

## `flektorctl host egress apply`

```text
Replace an outbound network policy

Usage: flektorctl host egress apply [OPTIONS] --policy-file <POLICY_FILE> --reason <REASON>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --organization <ORGANIZATION>
          Organization to change [default: the whole Host]
      --policy-file <POLICY_FILE>
          JSON file with the policy
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the policy is still at this revision [default: the current one]
  -h, --help
          Print help
```

## `flektorctl host egress get`

```text
Show the policy of one organization

Usage: flektorctl host egress get [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applies to
```

## `flektorctl host operators`

```text
Manage the operators an organization can use

Usage: flektorctl host operators [OPTIONS] <COMMAND>

Commands:
  allow  Replace the operators an organization can use
  list   List the operators an organization can use
  help   Print this message or the help of the given subcommand(s)
```

## `flektorctl host operators allow`

```text
Replace the operators an organization can use

Usage: flektorctl host operators allow [OPTIONS] --organization <ORGANIZATION> --operators-file <OPERATORS_FILE> --reason <REASON> --expected-revision <EXPECTED_REVISION>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --organization <ORGANIZATION>
          Organization the command applies to
      --operators-file <OPERATORS_FILE>
          JSON file with the allowed operators
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host operators list`

```text
List the operators an organization can use

Usage: flektorctl host operators list [OPTIONS] --organization <ORGANIZATION>

Options:
      --admin-endpoint <URL>         Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>      Read the administration token from a file
      --organization <ORGANIZATION>  Organization the command applies to
```

## `flektorctl host config`

```text
Manage the runtime configuration

Usage: flektorctl host config [OPTIONS] <COMMAND>

Commands:
  apply     Apply a configuration snapshot
  status    Show the effective configuration
  rollback  Return to an earlier configuration
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl host config apply`

```text
Apply a configuration snapshot

Usage: flektorctl host config apply [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <SNAPSHOT_FILE>

Arguments:
  <SNAPSHOT_FILE>  JSON file with the configuration snapshot

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host config status`

```text
Show the effective configuration

Usage: flektorctl host config status [OPTIONS]
```

## `flektorctl host config rollback`

```text
Return to an earlier configuration

Usage: flektorctl host config rollback [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> <REVISION>

Arguments:
  <REVISION>  Configuration revision to return to

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
  -h, --help
          Print help
```

## `flektorctl host ingress`

```text
Manage inbound events

Usage: flektorctl host ingress [OPTIONS] <COMMAND>

Commands:
  list-quarantined       List quarantined events, without their payloads
  reprocess-quarantined  Process quarantined events again
  help                   Print this message or the help of the given subcommand(s)
```

## `flektorctl host ingress reprocess-quarantined`

```text
Process quarantined events again

Usage: flektorctl host ingress reprocess-quarantined [OPTIONS] --tenant-id <TENANT_ID> --quarantine-id <QUARANTINE_IDS>... --expected-revision <EXPECTED_REVISION> --reason <REASON>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --tenant-id <TENANT_ID>
          Organization that owns the events
      --quarantine-id <QUARANTINE_IDS>...
          Quarantined event to process; repeat it for more events
      --expected-state <EXPECTED_STATE>
          State the events must have [default: quarantined] [possible values: quarantined, failed]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help
```

## `flektorctl host deployment`

```text
Manage worker deployments and rollouts

Usage: flektorctl host deployment [OPTIONS] <COMMAND>

Commands:
  list         List the builds of an environment
  get          Show one deployment
  set-state    Change the state of one build
  set-rollout  Set how executions are split between versions
  help         Print this message or the help of the given subcommand(s)
```

## `flektorctl host deployment list`

```text
List the builds of an environment

Usage: flektorctl host deployment list [OPTIONS] --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --organization-id <ORGANIZATION_ID>
          Organization of the deployment
      --project-id <PROJECT_ID>
          Project of the deployment
      --environment <ENVIRONMENT>
          Environment of the deployment
      --all
          Read every page
      --limit <LIMIT>
          Maximum number of builds in one page [default: 100]
      --page-token <PAGE_TOKEN>
          Continue from a page token returned earlier
  -h, --help
          Print help

Examples:
  flektorctl host deployment list --organization-id acme --project-id billing --environment production --output table
  flektorctl host deployment list --organization-id acme --project-id billing --environment production --page-token eyJ...
```

## `flektorctl host deployment get`

```text
Show one deployment

Usage: flektorctl host deployment get [OPTIONS] --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --deployment <DEPLOYMENT>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --organization-id <ORGANIZATION_ID>
          Organization of the deployment
      --project-id <PROJECT_ID>
          Project of the deployment
      --environment <ENVIRONMENT>
          Environment of the deployment
      --deployment <DEPLOYMENT>
          Deployment name
  -h, --help
          Print help

Examples:
  flektorctl host deployment get --organization-id acme --project-id billing --environment production --deployment invoices
```

## `flektorctl host deployment set-state`

```text
Change the state of one build

Usage: flektorctl host deployment set-state [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --deployment <DEPLOYMENT> --build-id <BUILD_ID> --state <STATE>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
      --organization-id <ORGANIZATION_ID>
          Organization of the deployment
      --project-id <PROJECT_ID>
          Project of the deployment
      --environment <ENVIRONMENT>
          Environment of the deployment
      --deployment <DEPLOYMENT>
          Deployment name
      --build-id <BUILD_ID>
          Build to change
      --state <STATE>
          New state of the build [possible values: ready, draining, retired]
  -h, --help
          Print help

Examples:
  flektorctl host deployment set-state --organization-id acme --project-id billing --environment production --deployment invoices --build-id build-42 --state draining --expected-revision 9 --reason replace-build
```

## `flektorctl host deployment set-rollout`

```text
Set how executions are split between versions

Usage: flektorctl host deployment set-rollout [OPTIONS] --reason <REASON> --expected-revision <EXPECTED_REVISION> --organization-id <ORGANIZATION_ID> --project-id <PROJECT_ID> --environment <ENVIRONMENT> --workflow-id <WORKFLOW_ID> --policy-file <POLICY_FILE>

Options:
      --admin-endpoint <URL>
          Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>
          Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>
          Read the administration token from a file
      --reason <REASON>
          Why the change is made; recorded in the audit trail
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --expected-revision <EXPECTED_REVISION>
          Apply the change only if the Host is still at this revision
      --organization-id <ORGANIZATION_ID>
          Organization of the deployment
      --project-id <PROJECT_ID>
          Project of the deployment
      --environment <ENVIRONMENT>
          Environment of the deployment
      --workflow-id <WORKFLOW_ID>
          Workflow identifier
      --policy-file <POLICY_FILE>
          JSON file with the rollout policy
  -h, --help
          Print help

Examples:
  flektorctl host deployment set-rollout --organization-id acme --project-id billing --environment production --workflow-id invoices --policy-file rollout.json --expected-revision 9 --reason promote-canary
```

## `flektorctl worker`

```text
Inspect connected workers

Usage: flektorctl worker [OPTIONS] <COMMAND>

Commands:
  list  List the connected workers
  help  Print this message or the help of the given subcommand(s)
```

## `flektorctl worker list`

```text
List the connected workers

Usage: flektorctl worker list [OPTIONS]

Options:
      --admin-endpoint <URL>     Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
      --admin-token <TOKEN>      Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
      --admin-token-file <FILE>  Read the administration token from a file
      --all                      Read every page
      --page-size <PAGE_SIZE>    Maximum number of workers in one page [default: 100]
      --page-token <PAGE_TOKEN>  Continue from a page token returned earlier

Examples:
  flektorctl worker list --page-size 50 --output table
```

## `flektorctl queue`

```text
Inspect executions that wait to start

Usage: flektorctl queue [OPTIONS] <COMMAND>

Commands:
  status  Show why an execution has not started
  help    Print this message or the help of the given subcommand(s)
```

## `flektorctl queue status`

```text
Show why an execution has not started

Usage: flektorctl queue status [OPTIONS] <EXECUTION_ID>

Arguments:
  <EXECUTION_ID>  Execution identifier

Examples:
  flektorctl queue status exec-123 --output json
```

## `flektorctl storage`

```text
Prepare the database of a Host

Usage: flektorctl storage [OPTIONS] <COMMAND>

Commands:
  migrate  Create or upgrade the storage schema
  status   Show which schema modules are installed
  help     Print this message or the help of the given subcommand(s)
```

## `flektorctl storage migrate`

```text
Create or upgrade the storage schema

Usage: flektorctl storage migrate [OPTIONS] <COMMAND>

Commands:
  postgres  Use a PostgreSQL database
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl storage migrate postgres`

```text
Use a PostgreSQL database

Usage: flektorctl storage migrate postgres [OPTIONS] --connection-ref <CONNECTION_REF>

Options:
      --connection-ref <CONNECTION_REF>
          Reference to the connection string, such as env:NAME or file:NAME
      --schema <SCHEMA>
          PostgreSQL schema that holds the tables
      --base <BASE>
          Group of schema modules to start from: `standard` (the default) or `minimal`
      --module <MODULES>
          Schema module to add to the base, such as `promises`. Repeat it for more modules. The output lists in `unconnected` the modules that create tables but add no SDK feature yet
      --secrets-dir <SECRETS_DIR>
          Directory that holds the files of file: references
  -h, --help
          Print help
```

## `flektorctl storage status`

```text
Show which schema modules are installed

Usage: flektorctl storage status [OPTIONS] <COMMAND>

Commands:
  postgres  Use a PostgreSQL database
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl storage status postgres`

```text
Use a PostgreSQL database

Usage: flektorctl storage status postgres [OPTIONS] --connection-ref <CONNECTION_REF>

Options:
      --connection-ref <CONNECTION_REF>
          Reference to the connection string, such as env:NAME or file:NAME
      --schema <SCHEMA>
          PostgreSQL schema that holds the tables
      --base <BASE>
          Group of schema modules to start from: `standard` (the default) or `minimal`
      --module <MODULES>
          Schema module to add to the base, such as `promises`. Repeat it for more modules. The output lists in `unconnected` the modules that create tables but add no SDK feature yet
      --secrets-dir <SECRETS_DIR>
          Directory that holds the files of file: references
  -h, --help
          Print help
```

## `flektorctl schedule`

```text
Start executions at set times

Usage: flektorctl schedule [OPTIONS] <COMMAND>

Commands:
  create    Create a schedule
  get       Show one schedule
  receipt   Show the recorded result of a schedule command
  list      List schedules
  update    Replace the workflow and specification of a schedule
  pause     Stop starting executions
  resume    Start executions again
  delete    Delete a schedule
  trigger   Start one execution now
  backfill  Start the executions of a past period
  help      Print this message or the help of the given subcommand(s)
```

## `flektorctl schedule create`

```text
Create a schedule

Usage: flektorctl schedule create [OPTIONS] --schedule-id <SCHEDULE_ID> --workflow-id <WORKFLOW_ID> --spec-file <SPEC_FILE>

Options:
      --schedule-id <SCHEDULE_ID>
          Schedule identifier
      --workflow-id <WORKFLOW_ID>
          Workflow identifier
      --workflow-version <WORKFLOW_VERSION>
          Exact workflow version to run
      --workflow-version-tag <WORKFLOW_VERSION_TAG>
          Workflow version tag to run
      --spec-file <SPEC_FILE>
          JSON file with the schedule specification
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help

Examples:
  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version 1.0.0 --spec-file schedule.json --command-id schedule-create-1
  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-create-2
```

## `flektorctl schedule get`

```text
Show one schedule

Usage: flektorctl schedule get [OPTIONS] <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Examples:
  flektorctl schedule get nightly --output json
```

## `flektorctl schedule receipt`

```text
Show the recorded result of a schedule command

Usage: flektorctl schedule receipt [OPTIONS] --command-id <COMMAND_ID> --kind <KIND> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --command-id <COMMAND_ID>  Identifier of the command to look up
      --kind <KIND>              What the command changed [possible values: write, occurrences]

Examples:
  flektorctl schedule receipt nightly --command-id schedule-create-1 --kind write --output json
```

## `flektorctl schedule list`

```text
List schedules

Usage: flektorctl schedule list [OPTIONS]

Options:
      --all              Read every page
      --limit <LIMIT>    Maximum number of schedules in one page [default: 50]
      --cursor <CURSOR>  Continue from a cursor returned earlier
      --status <STATUS>  Show only schedules in this state [possible values: active, paused, deleted]

Examples:
  flektorctl schedule list --status active --limit 50 --output table
```

## `flektorctl schedule update`

```text
Replace the workflow and specification of a schedule

Usage: flektorctl schedule update [OPTIONS] --workflow-id <WORKFLOW_ID> --spec-file <SPEC_FILE> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --workflow-id <WORKFLOW_ID>
          Workflow identifier
      --workflow-version <WORKFLOW_VERSION>
          Exact workflow version to run
      --workflow-version-tag <WORKFLOW_VERSION_TAG>
          Workflow version tag to run
      --spec-file <SPEC_FILE>
          JSON file with the schedule specification
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help

Examples:
  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version 1.0.1 --spec-file schedule.json --command-id schedule-update-1
  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-update-2
```

## `flektorctl schedule pause`

```text
Stop starting executions

Usage: flektorctl schedule pause [OPTIONS] <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl schedule pause nightly --expected-revision 4 --command-id schedule-pause-1
```

## `flektorctl schedule resume`

```text
Start executions again

Usage: flektorctl schedule resume [OPTIONS] <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
      --catch-up-count <CATCH_UP_COUNT>
          Missed runs to start, newest last
  -h, --help
          Print help

Examples:
  flektorctl schedule resume nightly --expected-revision 5 --command-id schedule-resume-1
  flektorctl schedule resume nightly --expected-revision 5 --catch-up-count 10 --command-id schedule-resume-2
```

## `flektorctl schedule delete`

```text
Delete a schedule

Usage: flektorctl schedule delete [OPTIONS] <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl schedule delete nightly --expected-revision 5 --command-id schedule-delete-1
```

## `flektorctl schedule trigger`

```text
Start one execution now

Usage: flektorctl schedule trigger [OPTIONS] --trigger-id <TRIGGER_ID> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --trigger-id <TRIGGER_ID>       Identifier of this manual run
      --expected-revision <REVISION>  Apply the change only if the resource is still at this revision
      --use-current-revision          Read the current revision and use it without asking
      --command-id <COMMAND_ID>       Identifier that makes a repeated request safe [default: generated]

Examples:
  flektorctl schedule trigger nightly --trigger-id manual-1 --expected-revision 5 --command-id schedule-trigger-1
```

## `flektorctl schedule backfill`

```text
Start the executions of a past period

Usage: flektorctl schedule backfill [OPTIONS] --from <FROM> --to <TO> <SCHEDULE_ID>

Arguments:
  <SCHEDULE_ID>  Schedule identifier

Options:
      --from <FROM>
          Start of the period, in RFC 3339
      --to <TO>
          End of the period, in RFC 3339
      --max-occurrences <MAX_OCCURRENCES>
          Maximum number of executions to start [default: 100]
      --expected-revision <REVISION>
          Apply the change only if the resource is still at this revision
      --use-current-revision
          Read the current revision and use it without asking
      --command-id <COMMAND_ID>
          Identifier that makes a repeated request safe [default: generated]
  -h, --help
          Print help

Examples:
  flektorctl schedule backfill nightly --from 2026-10-01T00:00:00Z --to 2026-10-08T00:00:00Z --max-occurrences 100 --expected-revision 5 --command-id schedule-backfill-1
```

## `flektorctl info`

```text
Show the version and capabilities of the Host

Usage: flektorctl info [OPTIONS]
```

## Machine-readable output

`--output json` returns a versioned object with `schemaVersion`, `command`, and `data`. Stream commands emit one versioned JSON object per line. Errors go to stderr as `{"schemaVersion":1,"command":...,"error":{"code","message","hint","exitCode"}}`. `--output jsonpath=...` selects from the command data object.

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
| 8 | The command worked, but the execution did not succeed (`execution start`, `wait`, and `watch`). |
