<a id="conector-kubernetes"></a>
# Kubernetes connector

<a id="resumen"></a>
## Summary

`flektor-kubernetes` is a private, optional official connector compiled with the `kubernetes`
feature. It declares `FLEKTOR.KUBERNETES:RUN` and has two Host execution paths:

- The default package delegates to `flektor.kubernetes.run.v1` and keeps its legacy
  `exitCode`/`logTail`/`artifactReferences` output contract.
- A configured Rust Host profile installs the operational provider in
  `connectors/kubernetes/provider`. It calls the Kubernetes API over HTTPS and returns separate,
  bounded stdout and stderr fields. Select this path with
  `ConnectorProfile.providerSettings["flektor-kubernetes"]`. A Rust SDK Host applies these settings only through a
  caller-registered provider that reads them with `ConnectorProviderContext::provider_settings`;
  unread settings fail the build with `INVALID_HOST_COMPOSITION`.

Neither path changes first-party v1 catalog membership. The provider accepts only Kubernetes Jobs built
from a fixed template; it does not accept arbitrary manifests or grant cluster-admin access.
The signed component manifest declares Kubernetes API server 1.33.1 as its minimum verified version;
the promotion workflow pins the matching Kind node image by digest. Activation checks the supported
operating system but does not install or probe the cluster.

<a id="ejemplo-de-uso"></a>
## Usage example

```json
{
  "id": "runClusterJob",
  "operation": "FLEKTOR.KUBERNETES:RUN",
  "input": {
    "image": "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "namespace": "jobs",
    "jobName": "nightly",
    "serviceAccountName": "flektor-worker",
    "command": ["/app/job"],
    "args": ["--date", "2026-10-28"],
    "secretNames": ["job-secret"],
    "kubeconfig": "@secret.KUBECONFIG",
    "timeoutMs": 30000,
    "maxLogBytes": 65536
  }
}
```

`jobName` is a validated prefix of at most 40 characters. The provider appends a deterministic
suffix derived from the durable invocation identity. The namespace and service account must be
granted together by the Host profile. `secretNames` refers only to pre-existing Kubernetes Secrets
also allowed by that profile.

<a id="host-provider"></a>
## Configured Host provider

`KubernetesProvider::configured_package` accepts a profile with these fields:

| Field | Limit and meaning |
| --- | --- |
| `allowedApiServers` | 1–32 HTTPS API origins. Each must match the kubeconfig server origin. |
| `allowedNamespaces` | 1–64 namespace keys, each with 1–64 allowed service-account names. |
| `kubeconfigSecretHandles` | 1–32 allowed secret handles for API credentials. |
| `maxCpuMillicores` | Required CPU request and limit, from 1 to 64,000 millicores. |
| `maxMemoryBytes` | Required memory request and limit, from 1 byte to 64 GiB. |
| `allowedSecretNames` | Optional set of at most 128 pre-existing Kubernetes Secret names. |
| `automountServiceAccountToken` | Defaults to `false`; enabling it requires an explicit profile grant. |
| `maxConcurrent` | Reservation ceiling, default 1 and maximum 256. |

The kubeconfig parser accepts a single current context and only embedded CA data plus either a
bearer token or a client certificate/key. It rejects exec and auth-provider plugins, file-based
credentials, insecure TLS, proxy settings, and unsupported fields. The API client disables proxies
and redirects, verifies TLS against the kubeconfig CA, and pins resolved addresses through the Host
egress policy before connecting.

The provider creates a deterministic Job with `backoffLimit: 0`, an active deadline derived from
the invocation deadline, bounded TTL, non-root execution, a read-only root filesystem, no
privilege escalation, dropped Linux capabilities, the RuntimeDefault seccomp profile, and matching
CPU/memory requests and limits. Before creating the Job, it creates a same-identity egress
NetworkPolicy that permits only the invocation's pinned destinations and ports; the cluster CNI must
enforce Kubernetes NetworkPolicy for this boundary to hold. Reconciliation accepts only the expected
Job identity and template.
The provider observes Job and Pod status, maps scheduling/image, container, and timeout failures
to distinct typed external errors, and deletes the Job with foreground propagation on success,
failure, cancellation, and timeout. If cleanup cannot be confirmed, the result is uncertain and
the reservation is retained for reconciliation.

Stdout and stderr are fetched independently with an 8 MiB maximum per stream and the invocation's
lower configured limit. The output contains `success`, `exitCode`, `stdout`, `stderr`,
`stdoutTruncated`, `stderrTruncated`, and `logsSuppressed`. Kubeconfig bytes, bearer tokens, client
identity material, and CA bytes are redacted. When a Kubernetes Secret is mounted, both logs are
suppressed because the workload may print its mounted secret. Secret values never appear in the
Job manifest or environment variables; the fixed template mounts only the names granted by policy
under `/run/secrets/` as read-only volumes.

Sources and test evidence: `connectors/kubernetes/src/lib.rs`,
`connectors/kubernetes/provider/src/{lib,client,profile,runner}.rs`,
`connectors/kubernetes/provider/tests/promotion.rs`, the provider's 22 unit tests and 14
promotion tests (one ignored), `sdk/rust/src/runtime/builder.rs` and its tests, and
`sdk/rust/tests/capability_examples.rs`. Workspace Kubernetes provider line coverage is 85.82%.
The provider enables `flektor-host/external-execution` without the embedded `host` feature; its
normal Cargo graph excludes `flektor-runtime`, `flektor-core`, and `flektor-host`.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

The provider supports only token or client-certificate kubeconfig credentials. It does not manage
clusters, cloud credentials, CRDs, arbitrary Pod fields, or stronger pod isolation. A mounted
Kubernetes Secret is selected by name, not populated by the workflow; log output is suppressed for
that invocation.

### Host capability contract

The default package remains a capability-forwarding path. Its request and response examples are
the linked JSON fixtures exercised by the Rust Host tests.

**Host obligations.** See the [shared Host capability obligations](18-connectors.md#shared-host-capability-obligations) and the operation-specific limits below.

#### `flektor.kubernetes.run.v1`

- **Request:** Requires digest-pinned `image`, `jobName` prefix, and `serviceAccountName` strings.
  `namespace` defaults to `default`; `command` and `args` are bounded string arrays;
  `secretNames` is a bounded array; and `kubeconfig` is an opaque `@secret.NAME` handle.
  `timeoutMs` is 1–300,000 and `maxLogBytes` is 1 byte–8 MiB.
- **Response:** Host JSON may contain nullable integer `exitCode`, string `logTail`, and an
  `artifactReferences` array. The default provider bounds `logTail` by `maxLogBytes` and returns
  boolean `logTruncated`.
- **Limits:** The Host capability owns cluster authorization, egress, timeout, output limits, and
  secret resolution. Keep credentials out of logs and outputs.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `FLEKTOR.KUBERNETES.RESPONSE_INVALID`,
  `FLEKTOR.KUBERNETES.SECRET_INVALID`, and host-specific typed cluster errors; messages must not
  disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/kubernetes/tests/fixtures/capability-kubernetes-run.request.json),
  [response](../../connectors/kubernetes/tests/fixtures/capability-kubernetes-run.response.json).
- **Example Host:** [`kubernetes_host_example_executes_operator`](../../connectors/kubernetes/provider/tests/promotion.rs).

## First-party release package

The private Cargo package `flektor-connector-kubernetes-provider` builds `flektor-kubernetes-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `kubernetes`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
