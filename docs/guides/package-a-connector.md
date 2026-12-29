# Package a connector as a separate process

`flektorctl` creates a project whose connector runs in its own process, checks it, and writes a local
package. The commands read and write local files only. They need no context, organization, or Host.

```text
flektorctl plugin init my-echo
cd my-echo
cargo build --release
flektorctl plugin test .
flektorctl plugin validate .
flektorctl plugin package . --out dist
```

- `init` creates an echo operator, its fixtures, and `flektor-plugin.json`, which declares the
  permissions. It asks for none. It never writes into a directory that contains files. The Flektor
  packages are not published yet, so add `--sdk-source <checkout>` to build against a local checkout.
- `test` starts the executable, sends each input in `fixtures/`, and compares the output or the error
  code. The report names the cases that failed, never their values.
- `validate` compares the package identity and operator descriptors that the executable reports with
  the package rules. It prints the hash that a user accepts for the permissions.
- `package` writes an archive that `flektorctl plugin install` can read. Equal inputs produce equal
  bytes. The archive is unsigned; publishing and signing are separate steps.

On macOS and Windows, `flektorctl plugin install` refuses an unsigned native package with
`PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED`. Those platforms need a signed index beside the archive and
`--trust-root-key`. Linux can install the unsigned archive after you accept its permissions. The
[plugin trust model](../security/plugin-trust-model.md) explains the difference.

`init` never runs code. The other commands run the executable of the project, so use them only with
code that you trust.

Read [write a connector](write-a-connector.md) for the operator code and its rules, and
[choose an extension](choose-an-extension.md) to compare this with a local handler or a worker.
