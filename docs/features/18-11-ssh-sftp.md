<a id="conector-sshsftp"></a>
# SSH/SFTP connector

<a id="resumen"></a>
## Summary

`flektor-ssh` is an official connector compiled with the opt-in `ssh` feature. It provides
`FLEKTOR.SSH:RUN` and `FLEKTOR.SSH:SFTP`.

The default package delegates requests to `flektor.ssh.exec.v1` or
`flektor.ssh.transfer.v1`. A configured Rust Host profile selects the direct `russh` and
`russh-sftp` provider in `connectors/ssh/provider`; that mode requires the Host reservation,
journal, secret, and egress services. Configuring a profile is opt-in and does not change the SDK's
default feature set.

The direct Rust provider supports Ed25519 and ECDSA P-256/P-384/P-521 host keys and private-key
authentication. RSA host-key negotiation and RSA private-key authentication are disabled; RSA was
removed from the `russh` feature graph to pass the repository dependency-security gate. The provider
enables only the `russh` features for the key exchanges, ciphers, and host keys that a profile can
permit; SHA-1, CBC, and 3DES stay out of the build. Password authentication and the
capability-forwarding route are unchanged.
The signed component requirement declares SSH-2.0, the protocol floor implemented by the provider;
it does not name a minimum OpenSSH release. Activation checks operating-system support but does not
install or probe an SSH server.

<a id="ejemplo-de-uso"></a>
## Usage example

Remote execution uses structured `argv`; shell metacharacters in each value are quoted as literal
arguments for the remote POSIX shell.

```json
{
  "id": "remoteUname",
  "operation": "FLEKTOR.SSH:RUN",
  "input": {
    "host": "server.example",
    "port": 22,
    "username": "runner",
    "knownHosts": "server.example ssh-ed25519 AAAA",
    "hostKey": "SHA256:fingerprint",
    "privateKey": "@secret.SSH_KEY",
    "argv": ["uname", "-a"],
    "timeoutMs": 1000
  }
}
```

SFTP transfers a file between a profile-approved local root and remote root.

```json
{
  "id": "uploadReport",
  "operation": "FLEKTOR.SSH:SFTP",
  "input": {
    "host": "server.example",
    "port": 22,
    "username": "runner",
    "knownHosts": "server.example ssh-ed25519 AAAA",
    "hostKey": "SHA256:fingerprint",
    "privateKey": "@secret.SSH_KEY",
    "direction": "upload",
    "source": "/var/lib/flektor/transfers/report.txt",
    "destination": "/srv/flektor/report.txt",
    "timeoutMs": 1000
  }
}
```

The configured Host profile is provided under `ConnectorProfile.provider_settings["flektor-ssh"]`.
Its value has this shape:

```json
{
  "allowedHosts": [{"host": "server.example", "port": 22}],
  "localRoots": ["/var/lib/flektor/transfers"],
  "remoteRoots": ["/srv/flektor"],
  "maxFileBytes": 67108864,
  "maxTransferBytes": 134217728,
  "bufferBytes": 65536,
  "maxStdoutBytes": 1048576,
  "maxStderrBytes": 1048576,
  "maxTimeoutMs": 300000,
  "maxConcurrent": 8
}
```

The profile allows at most 64 exact host/port grants and 32 local and remote roots. Local roots
must exist and are canonicalized at profile load. Remote roots and transfer paths are normalized;
`..`, symlink escapes, and out-of-root paths are denied. File and transfer ceilings are nonzero,
with a 2 GiB maximum transfer ceiling. Buffers range from 4 KiB to 1 MiB; each output stream is
capped at 1 MiB; concurrency is at most 256. Workflow `timeoutMs` is capped at 300 seconds and by
the profile ceiling. Algorithm allowlists default to the provider's modern KEX, cipher, and MAC
sets; the profile may select a nonempty subset of those names.

## Host-key and credential policy

The configured provider requires both a SHA-256 `hostKey` fingerprint and matching exact-host
`knownHosts` material. It checks both during the SSH handshake before attempting authentication.
Unknown keys, changed keys, wildcard entries, hashed entries, and fingerprint-only trust are not
accepted. There is no trust-on-first-use or host-key bypass option. Password and private-key
handles are resolved for each attempt; resolved secret buffers are zeroized and are redacted from
successful output. Rejected credentials return the generic `EXTERNAL_AUTH_FAILED` code.

## Execution and transfer behavior

`RUN` returns `exitCode`, bounded `stdout` and `stderr`, and a truncation flag for each stream. A
nonzero code returns `EXTERNAL_REMOTE_FAILED` with the code in structured details. Passing
`["sh", "-c", "..."]` explicitly asks the remote host to interpret a shell command; the connector
does not expand metacharacters supplied as ordinary argv values.

`SFTP` uses a fixed-size buffer, caps file and transfer bytes, writes downloads to a local
identity-derived temporary path, and atomically renames the completed file into place. Uploads use
an identity-derived remote temporary path and rename it to the final destination after completion.
Retries reconcile the journal and matching temporary or completed content before starting another
transfer. Cancellation closes the SSH session, releases the reservation when the result is known,
and removes temporary files where possible. If cleanup or a remote command outcome cannot be
confirmed, the provider returns `EXTERNAL_OUTCOME_UNCERTAIN` and retains the reservation for
reconciliation.

## Source and evidence

The workflow-facing contract is in `connectors/ssh/src/lib.rs`. The Host provider is in
`connectors/ssh/provider/src/{lib.rs,profile.rs,client.rs,runner.rs}`; the runtime profile route is
in `sdk/rust/src/runtime/builder.rs`, and SSH egress matching is in
`engine/host-api/src/ports/egress.rs`. Local SSH/SFTP conformance is in
`connectors/ssh/provider/tests/promotion.rs`; provider unit tests cover profile, algorithm,
host-key, command quoting, and output bounds. The feature and operation status remain opt-in and
The provider enables `flektor-host/external-execution` without the embedded `host` feature; its
normal Cargo graph excludes `flektor-runtime`, `flektor-core`, and `flektor-host`.

<a id="host-capability-contract"></a>
## Host capability contract

When no configured Host provider profile is present, the connector forwards the validated input to
the matching Host capability. These versioned fixtures describe that route.

### `flektor.ssh.exec.v1`

- **Request:** Required `host`, `username`, `knownHosts`, `hostKey`, and nonempty `argv` are
  supplied. `port` is 1–65,535 (default 22); optional `privateKey` and `password` values use
  `@secret.NAME` handles; `timeoutMs` is 1–300,000. `argv` has at most 128 elements, a combined
  64 KiB maximum, and no NUL bytes.
- **Response:** `exitCode`, `stdout`, `stderr`, `stdoutTruncated`, and `stderrTruncated` describe the
  command result. A Host implementation must cap output before materializing it.
- **Errors:** Host failures remain typed `OperatorError` values. Authentication, host-key,
  algorithm, policy, timeout, remote-exit, and uncertain-outcome failures use stable `EXTERNAL_*`
  codes and do not disclose secret or payload contents.
- **Fixture:** [request](../../connectors/ssh/tests/fixtures/capability-ssh-exec.request.json),
  [response](../../connectors/ssh/tests/fixtures/capability-ssh-exec.response.json).
- **Host example:** `sdk/rust/tests/capability_examples.rs`.

### `flektor.ssh.transfer.v1`

- **Request:** Required `host`, `username`, `knownHosts`, `hostKey`, `direction`, `source`, and
  `destination`; direction is `upload` or `download`. `port` is 1–65,535 (default 22), optional
  credentials use `@secret.NAME` handles, and `timeoutMs` is 1–300,000.
- **Response:** `transferredBytes` is a nonnegative integer.
- **Limits:** A Host implementation verifies the remote host key, authorizes egress, resolves
  credentials through secret handles, restricts approved local and remote paths, caps bytes and
  duration, and redacts credentials from diagnostics.
- **Fixture:** [request](../../connectors/ssh/tests/fixtures/capability-ssh-transfer.request.json),
  [response](../../connectors/ssh/tests/fixtures/capability-ssh-transfer.response.json).
- **Host example:** `sdk/rust/tests/capability_examples.rs`.

## First-party release package

The private Cargo package `flektor-connector-ssh-provider` builds `flektor-ssh-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `ssh`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
