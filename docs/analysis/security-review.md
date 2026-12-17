# Security review

Reviewed on 2026-11-15 against commit `cab8fae14bd15c81269d9fa53caf842a799039c9`.
This is a scoped source review, not a complete penetration test or assurance of security. It
examines selected paths in the current workspace. Source links name the symbol and use the line at
the reviewed commit; the line may move as the code evolves, so locate the symbol instead of the
number. No application or infrastructure configuration was inspected, and no exploit was executed.

## Scope and threat model

The review considers a remote caller, an authenticated control client with limited intended
privileges, an untrusted or compromised native plugin, and another local OS user. Actual impact
requires the conditions in each finding. In particular, a shared temporary directory, a multiuser
host, untrusted native packages, and multiple control principals are deployment choices, not
assumptions about every Flektor installation.

The review traced selected code for sidecar launch and recovery, Linux enforcement, embedded
control authentication and authorization, HTTP ingress, workflow egress, file-backed secrets,
plugin index verification and extraction, and the loopback C ABI. It also inspected the security
feature guide and the dependency audit workflow. It did not systematically review every connector,
SDK, protocol handler, persistence adapter, deployment artifact, or dependency. Severity describes
potential impact when the stated prerequisites hold, not a measured exploit rate.

## Prioritized findings

| ID | Priority | Finding | Likelihood and prerequisite difficulty | Evidence status |
| --- | --- | --- | --- | --- |
| SEC-01 | High on a multiuser Linux host with the default root; Medium otherwise | Sidecar launch credential is included in a directory name and, when a digest is pinned, in the executable path | Needs a local user able to list the parent or read a process command line, plus network reach to the sidecar endpoint | Source-confirmed exposure under a readable parent; exploitation not exercised |
| SEC-02 | Medium (High if the Host runs as root with the default root) | Writable sidecar recovery registry can be forged to terminate a process | Needs write access to the registry root and a victim process the Host may signal | Source-confirmed trust boundary; exploitation not exercised |
| SEC-03 | High when untrusted native plugins are accepted; not applicable otherwise | Linux isolated sidecar networking can bypass host egress policy | Needs an untrusted or compromised native plugin and a permissive network | Source-confirmed policy gap; kernel behavior not tested here |
| SEC-04 | Design limit | Embedded control bearer grants broad access despite selected authorization checks | Needs the bearer; matches the documented single-trusted-tenant model | Source-confirmed documented behavior; impact depends on intended trust model |
| SEC-05 | Medium to Low | GitHub delivery and event headers are not bound by the body signature | Needs a previously captured valid signed body and an allowlisted peer | Source-confirmed replay and event-selection exposure; exploitation not exercised |

The priorities are the reviewer's judgment of impact when the prerequisites hold. They are not
assigned severities under [SECURITY.md](../../SECURITY.md) or the response windows in
[the patching policy](../security/patching.md), which govern a confirmed vulnerability once the
Security maintainer triages it. The single-trusted-tenant model in `SECURITY.md` is why SEC-04 is a
design limit and not a defect.

### SEC-01: Sidecar credential disclosed through filesystem metadata

**Prerequisites.** An attacker can list the parent of a running sidecar's working directory, or
read a process registry record that contains its path. The default root is the OS temporary
folder; its accessibility depends on OS and deployment. A configured private parent can mitigate
exposure. The attacker must also reach the sidecar's local endpoint.

**Evidence.** The supervisor generates `launch_token`, sends it to the child as
`FLEKTOR_PLUGIN_AUTH_TOKEN`, and uses it as the generation credential
([supervisor](../../hosting/src/plugin_host/supervisor.rs#L1463),
[environment](../../hosting/src/plugin_host/supervisor.rs#L1563)). The working directory
name includes that same token and is created under the configured root or `temp_dir()`
([files](../../hosting/src/plugin_host/supervisor/files.rs#L64)). A process record also
contains the working directory and is written with `fs::write`, without an explicit restrictive
creation mode ([registry](../../hosting/src/plugin_host/supervisor/pid_registry.rs#L94),
[write](../../hosting/src/plugin_host/supervisor/pid_registry.rs#L218)). Actual record
permissions depend on the platform and umask. Restricting the child directory itself would not
hide its name from a user able to list the parent.

There is a second channel. When a SHA-256 digest is pinned, `prepare_plugin_files` copies the
verified executable to `<working directory>/verified-plugin`
([files](../../hosting/src/plugin_host/supervisor/files.rs#L64)), and the supervisor starts
that path with `Command::new(&executable)`, so the token is part of the process `argv[0]`. On Linux
the command line of another user's process is readable through `/proc/<pid>/cmdline` unless the
host mounts `/proc` with `hidepid`; on macOS and Windows `ps` and the process APIs have similar
visibility rules. The environment variable itself is not affected: `/proc/<pid>/environ` is
readable only by the owner. The default root is `std::env::temp_dir()`, which on Linux is the
shared `/tmp`; on macOS and Windows it is a per-user directory, which lowers the exposure of the
directory name there but not of the command line. A remediation that only moves the directory is
therefore incomplete.

The sidecar `Execute` endpoint accepts the launch token before dispatching the supplied request
([server](../../hosting/src/plugin_host/server.rs#L723)). Impact depends on the installed
handler and its access: unauthorized invocation can trigger work or consume resources. Host
secret and capability callbacks additionally check an active invocation token and permissions;
this review does not establish that the launch token alone retrieves secrets
([callback](../../hosting/src/plugin_host/supervisor.rs#L2349)).

**Remediation.** Separate the directory identifier from all authentication material. Create an
owner-only directory and registry using atomic creation and restrictive permissions or ACLs;
validate the configured parent. Avoid storing credentials in paths, records, or diagnostics.
Consider a transport with OS peer authentication in addition to a generation credential. Make
sure the executable path and every process argument are also free of the credential.

**Acceptance checks.** From a different local user, list the shared parent, read any permitted
records and read the sidecar command line without learning the token; reject direct `Execute` with
an invalid credential; verify that restart revokes the old credential and that logs and recovery
records do not disclose it. Cover the supported platforms and a permissive umask.

### SEC-02: Recovery trusts attacker-created process records

**Prerequisites.** An attacker can create a regular `.pid` file in a registry root that the host
will scan, and can obtain matching process metadata. The host must have OS permission to signal
the selected process. This is a local availability risk; a private registry root prevents this
particular injection path.

**Evidence.** Startup scans each configured root or the OS temporary directory
([supervisor](../../hosting/src/plugin_host/supervisor.rs#L1412)). The registry reads regular
`.pid` files from that root without establishing that they were created by this host
([reader](../../hosting/src/plugin_host/supervisor/pid_registry.rs#L235)). A record supplies
the process ID, start time, executable, owner identity and working directory. The sweep checks
that the target still matches those supplied values and that the alleged owner is absent; it then
calls `kill` ([sweep](../../hosting/src/plugin_host/supervisor/pid_registry.rs#L163)). The
working-directory ownership check verifies a path prefix and parent, not provenance
([check](../../hosting/src/plugin_host/supervisor/pid_registry.rs#L254)). Matching the values
protects against PID reuse but does not authenticate the record that supplies them. The values an
attacker must supply (PID, start time and executable of a victim process, and the PID and start
time of a dead owner) are readable from the process table by any local user. The sweep also
removes the working directory a record names when it matches the plugin-prefixed name under the
root, and `read_records` reads every `.pid` file in the root with an unbounded `fs::read`, so an
oversized file placed in a shared root costs memory at startup. Impact is larger when the Host runs
with privileges that let it signal processes of other users, because the victim is then any such
process.

**Remediation.** Store recovery records in a host-owned directory inaccessible to other users,
created and verified securely before use. Refuse untrusted ownership, permissions, symlinks and
unsafe parent paths. Bind a record to a verifiable host-owned process or OS mechanism and avoid
signalling processes solely on the authority of mutable file contents. Account for crash recovery
and concurrent hosts explicitly.

**Acceptance checks.** On a multiuser fixture, plant a syntactically valid forged record and
confirm that startup never signals the victim. Also cover valid orphan cleanup, PID reuse,
symlinks, ownership changes and simultaneous host instances. Use a disposable child as the victim.

### SEC-03: Isolated native sidecar can access network outside mediated egress

**Prerequisites.** An untrusted or compromised native sidecar runs with Linux isolated enforcement,
and the surrounding network allows the relevant traffic. This finding concerns the OS boundary,
not the behavior of a cooperative sidecar using the host callback. A separate network namespace
or firewall may prevent the traffic.

**Evidence.** The Landlock policy handles TCP bind and connect rights
([constants](../../plugins/api/src/sandbox_linux.rs#L49)) and permits TCP connections by the host
callback **port** ([rules](../../plugins/api/src/sandbox_linux.rs#L1035)). The ruleset does not
restrict that TCP rule to loopback. The isolated sidecar path sets `deny_sockets` to false
([preparation](../../plugins/api/src/sandbox_linux.rs#L1040)); the separate socket-denying seccomp
filter is used for another enforcement path. The configured handled network rights do not cover
UDP, and this path does not establish a network namespace. Thus an attacker-controlled plugin may
send UDP traffic directly, and may connect to an address reachable on the callback port, subject
to external policy. Such traffic does not pass through the host capability callback and its
invocation and egress checks. The existing guide already states that Landlock is not an
IP-destination network namespace ([security guide](../features/23-security.md#deployment-profiles)).
The same guide says production native sidecars select `isolated` and that Linux must prepare
cgroups and Landlock before launch, which a reader can take to include network isolation. The
Shell connector shows the repository's existing precedent for real network isolation: its hermetic
mode uses a user and network namespace through the Host's absolute `unshare` executable and fails
closed when the namespace is unavailable
([guide](../features/23-security.md), `connectors/shell/provider/src/{profile,runner}.rs`).
Native sidecars do not use that mechanism.

This can permit exfiltration of data legitimately available to the sidecar or direct access to
network services, depending on routing and firewall rules. It does not demonstrate compromise of
the host, and was not tested on a kernel in this review.

**Remediation.** Define the native plugin network guarantee explicitly. If mediated egress is
required, enforce it independently of cooperative plugin code, for example with an isolated
network namespace and an authenticated local channel, or a suitably restrictive kernel and
network policy covering TCP, UDP and other relevant families. Fail closed when that guarantee
cannot be established. Review inherited descriptors and local sockets as part of the same boundary.

**Acceptance checks.** On a disposable Linux host with required cgroup and Landlock support, have
a plugin attempt UDP, TCP to a remote address using the callback port, TCP to another port,
and access to local sockets. Verify denied paths while legitimate authenticated callbacks work.
Repeat with hermetic and non-hermetic invocations and document any intended exceptions.

### SEC-04: Embedded control is a broad bearer boundary

The embedded control host authenticates against a shared token
([authentication](../../hosting/src/embedded_host.rs#L1211)). For example, registration checks
that token before registering a graph workflow
([registration](../../hosting/src/embedded_host/control/workflow.rs#L58)); execution detail checks
the token and compares the requested scope with the execution, without consulting a principal's
permission for that operation ([query](../../hosting/src/embedded_host/control/queries.rs#L104)).
Some other operations, including visibility queries, verify an identity and invoke an authorization
port ([visibility](../../hosting/src/embedded_host/visibility.rs#L34)). The guide explicitly
states that the port does not authorize every engine or control operation.

The documented 1.0 trust model is one trusted tenant per Host. This is a documented design limit
rather than proof of an authentication bypass. A holder of the
shared bearer must be treated as broadly trusted; comparing requested and stored scope does not
by itself establish a caller's entitlement to that scope. If the product intends tenant isolation
or separate reader and writer privileges on this surface, define and enforce a permission matrix
for every operation, fail closed when its policy is unavailable, and add cross-scope and
cross-role tests. Until then, restrict distribution of the bearer and protect the local endpoint.

### SEC-05: GitHub signature does not authenticate delivery metadata

**Prerequisites.** A caller obtains a valid signed body and signature, for example from a proxy or
log that records deliveries, and can send a request from a peer the route admits. A non-loopback
route must list that peer in `allowed_remote_ips`; the route-level bearer is optional for GitHub
routes, because the GitHub signature profile satisfies the authentication requirement. A trusted
forwarding proxy, compromised credential, or exposed request can change that risk; HMAC alone does
not prevent it. This is not a claim that a remote unauthenticated attacker can bypass the other
route controls.

**Evidence.** Signature verification signs only the body
([verification](../../hosting/src/ingress_http.rs#L444)). Separately, the adapter accepts
the delivery ID and event type from headers, checking the ID's format and event allowlist
([headers](../../hosting/src/ingress_http.rs#L499)). It then incorporates the supplied
delivery ID into the ingress identity ([ingest](../../hosting/src/ingress_http.rs#L913),
[identity](../../hosting/src/ingress_http.rs#L1099)). A replay with a different valid GUID
therefore produces a different delivery identity; changing the event header to another allowed
type can also change routing semantics without changing the signed body: the event name becomes
the event type and is the only place the event kind is carried, because the JSON body does not
contain it. The eventual effect depends on the binding, downstream validation and idempotency
behavior. The HTTP contract that pins the identity and response codes is version 1
([GitHub contract](../../hosting/tests/fixtures/ingress-http/github-contract-v1.json)), so a fix
must be additive.

**Remediation.** Treat these headers as unauthenticated unless a trusted intermediary binds them
to the verified request. Define a replay policy suitable for GitHub's body-only signature, for
example a bounded durable record of signed payload fingerprints combined with trusted delivery
metadata. Evaluate legitimate identical payloads and retries before choosing a deduplication rule.
Keep bearer, peer and TLS protections in place and document the remaining replay window.

**Acceptance checks.** Replay a captured fixture using a different delivery ID and each allowed
event type; verify the chosen policy prevents unintended repeated effects or misclassification.
Also test legitimate redeliveries, identical legitimate payloads and retention expiry.

## Other reviewed controls and residual questions

- **Ingress.** The HTTP adapter checks the actual peer and configured bearer before reading the
  body, and bounds rate, concurrency and body size
  ([handler](../../hosting/src/ingress_http.rs#L764)). GitHub signatures are computed on
  the original body and compared in constant time within configured key windows
  ([verification](../../hosting/src/ingress_http.rs#L444)). Reverse-proxy peer identity,
  public TLS termination, and real deployment rate limits remain configuration responsibilities.
- **Workflow egress.** The policy checks private and special-use addresses, including several IPv6
  translation ranges ([address checks](../../engine/host-api/src/ports/egress.rs#L712)). The HTTP
  client pool uses approved DNS addresses and disables automatic redirects
  ([pool](../../engine/host-api/src/egress.rs#L75)). These observations do not establish coverage
  for every connector or alternative provider; SEC-03 concerns a direct native-plugin path.
- **Package trust.** Index verification checks Ed25519 signatures, registry, expiration and
  sequence state ([verification](../../hosting/src/plugin_manager/verification.rs#L106)).
  The installer bounds archive entries and contents, checks paths, and rejects non-regular entries
  ([extraction](../../hosting/src/plugin_manager/manager/installer.rs#L770)). Review root
  provisioning, ledger storage permissions, rollback after crash, and installed artifact races in
  the actual deployment before relying on the chain.
- **File secrets.** The file provider validates names, opens the final component without following
  symlinks on supported platforms, and checks the opened file's type and Unix mode
  ([provider](../../hosting/src/secrets/file/mod.rs#L33)). It relies on the configured root
  and its parent path being protected; Windows ACLs and deployment-specific secret storage were
  not assessed. File reads are not bounded here, so a writable secret directory also warrants a
  resource-exhaustion review.
- **C ABI.** The selected entry points document pointer obligations, bound startup options, and
  use panic containment ([start](../../apps/loopback/src/ffi.rs#L319)). The caller must still
  provide valid pointers and honor handle and buffer lifetimes; static reading is not a memory
  safety proof. Cross-language lifetime and concurrent close behavior need dedicated testing.
- **Transport.** The engine listener rejects non-loopback binding without an authenticator, but
  TLS termination is external ([server](../../hosting/src/transport_impl/engine_service/server.rs#L116)).
  Authenticate and protect the proxy-to-engine hop as well as the public hop. Per-connection
  limits alone do not establish a global connection limit.
- **Dependencies (baseline review).** The earlier `cargo audit --no-fetch` scanned 772 locked Rust
  dependencies against 1,509 advisories in the locally cached database and warned that the crates.io
  index lock could not be obtained. That offline result was not a current vulnerability clearance.
  The refreshed, cross-ecosystem lockfile audit below supersedes it for current advisory counts.

## Suggested verification sequence

1. Fix SEC-01 and SEC-02 together around a private, authenticated lifecycle for sidecar files;
   retain separate regression cases for credential disclosure and forged records.
2. Decide and enforce the intended native-plugin network boundary for SEC-03; validate it on
   supported Linux kernels with a delegated cgroup and an external traffic observer.
3. Decide whether the embedded control bearer represents a fully trusted operator. If not, define
   and test per-operation authorization and tenant isolation before exposing it to distinct roles.
4. Define replay and event-header handling for GitHub ingress and verify it with signed fixtures.
5. Run current Rust and cross-ecosystem advisory audits with refreshed databases; review the
   pinned SDK and connector dependencies and the release SBOM.
6. Conduct a deployment-specific test of TLS, identity, worker admission, ingress, external
   providers, secret stores, and network policies. Exercise fault, cancellation, replay and
   resource exhaustion paths, then independently review the fixes and repeat the affected probes.

## Review evidence and limitations

**Refreshed advisory audit (2026-12-14).** The repository audit completed online with
`osv-scanner 2.6.0` (`osv-scalibr 0.5.2`) through
`python3 scripts/internal/audit_ecosystems.py --output target/security/audit-report.json`. It
queried all six registered Rust lockfiles and both registered TypeScript lockfiles. Rust reported
0 critical, 2 high, 0 medium, 0 low, and 35 unknown-severity findings; TypeScript reported 0
critical, 0 high, 2 medium, 0 low, and 0 unknown-severity findings. The repository policy verdict
was non-blocking, with no expired exceptions; this is not a zero-findings claim. The three active
exceptions were `RUSTSEC-2026-0194` and `RUSTSEC-2026-0195` for `quick-xml` 0.39.4 in Polars' scoped
non-cloud use, and `RUSTSEC-2026-0459` for the optional, uncompiled `libsqlite3-sys` dependency.
All three expire 2027-02-12. The online lookup date is recorded here; this scanner report does not
expose an OSV database snapshot identifier or last-updated timestamp, so the underlying snapshot
date could not be independently recorded.

The findings above are based on reading repository source and documented contracts. No exploit,
network scan, kernel isolation test, fuzz campaign, load test, production configuration review,
or release-SBOM audit was performed. Existing tests found in the source are evidence of intended
coverage, not tests run during this review. The registered lockfile advisory audit and Markdown
checks are reported separately from exploitation evidence. No fixes are included in this report.
