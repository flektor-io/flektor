# Choose how to extend Flektor

There are three ways to run your own operation in a workflow. Start with a local operation. Move to a
worker when the code must run in another process, and to an installed package when others will install it.

| | Local operation | Remote worker | Installed package |
| --- | --- | --- | --- |
| Choose it when | One application owns the workflow and the operation | The operation needs its own machines, scaling, or release schedule | Several Hosts install the same operation |
| Work for the author | A typed handler and a descriptor | A handler, an operation name, and a running service | The same handler, plus a signed archive for each target |
| Released with | The application | The worker | The package version |
| Who you trust | The application itself | Whoever holds the worker credentials | The registry that signed the package |
| Isolation | None | A separate process that you run | Depends on the [platform and policy](../security/plugin-trust-model.md) |
| Credentials | Rust: secret handles that the Host resolves. TypeScript: a resolver that you supply | Managed by the worker | Secret handles that the Host resolves for each call |
| Cancellation | The invocation reports it | The Host sends a cancel event | The Host closes the call |
| Rust entry point | `AdapterBundle::connector_package` | `flektor_sdk::worker::ActivationWorker` | `SidecarLauncher::run_package_sidecar` |
| TypeScript entry point | `defineHostOperator` | `ProtocolWorker` or `Worker` | `defineOperator` and `createPluginHost` |

See [release availability](../reference/release-availability.md) for what is published today.

## The same operation in all three

The [extension test](../../sdk/rust/tests/extension_levels.rs) runs one echo operation as a local handler,
as a remote worker, and as a package in its own process. All three use the same
[inputs, outputs, and errors](../../sdk/rust/tests/fixtures/extension-levels.json):

```sh
cargo test -p flektor-sdk --features plugin-host,protocol --test extension_levels
```

The error code is the same in the three cases. The error message is not: a package replaces it with a
general text, so do not put information that callers need in the message.

To write the operation, follow [Write a connector](write-a-connector.md).

## When the operation changes something outside

An echo has no effects. For an operation that sends a payment or creates a resource, also decide:

- **Effect class.** Declare `idempotent`, `idempotent_by_key`, or `at_least_once`. Do not declare `pure`.
- **Retry.** Send a key to the external service if it accepts one. `Invocation.idempotency_key` is the
  same on every attempt. The key of a worker activation is different: it stays the same when the Host
  delivers the activation again, but it changes when the engine retries the node. For an effect that
  must happen once per node, build the key from the execution, run, and node of the task.
- **Unknown result.** After a timeout the effect may have happened. Query the external service before you
  repeat an `at_least_once` operation.
- **Tenant.** Registering an operation does not allow every tenant to use it. An administrator sets the
  [operator allow-set](../features/17-plugins.md) of each organization.

A separate process is not a security boundary by itself. It can still read files and use the network with
the permissions of its user, unless the platform enforces isolation.

## What is not supported

- An isolated native package on Windows or macOS. The Host rejects it and does not start it unisolated.
- A package installed without a signed index, in a production Host. It is marked `local_unverified`.
- Registering an operation over the network with `RegisterOperator`. Install a package instead.
- A TypeScript local operation outside the `APP.<area>:<operation>` namespace.
- A worker result after its lease was replaced. The Host rejects it, and the new attempt decides.
