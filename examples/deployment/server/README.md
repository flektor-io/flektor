# Local server image

This example puts `flektor-server` in an image. It runs one order in memory without a network, or two
servers that share PostgreSQL. It is a **local evaluation**, not a released product: no image is published, and the server is not in the release
scope. [ADR 0004](../../../docs/architecture/adr-0004-server-product.md) explains what a released server
still needs.

## What it can do

| | Local mode | Profile mode, `--config` |
| --- | --- | --- |
| Storage | Memory only. A restart loses every execution. | PostgreSQL, or memory if the file says so |
| Clients | Only containers that share its network namespace, such as a sidecar | Any client with a token of your identity provider |
| Targets tested | `linux/amd64` and `linux/arm64` with glibc | `linux/amd64` and `linux/arm64` with glibc |

Local mode refuses any listener outside loopback, so `--publish` does not reach it. Do not work around that
with a proxy: a single static token is not enough for a public listener. Use a
[server profile](../../../docs/features/21-configuration-and-deployment.md#server-profile) instead.

## Build the image

Build the two binaries on Linux with glibc, from the repository root:

```sh
cargo build --release --locked -p flektor-cli --features server --bin flektor-server --bin flektorctl
bash examples/deployment/server/scripts/stage-artifacts.sh target/release
```

The second command copies the binaries, the license, and the third-party notices to `.build/` and writes
their checksums. The image build checks them and stops if a file changed.

Choose a base image with glibc 2.36 or newer, `libgcc`, and CA certificates, and pin it by digest. Both
modes stop at startup without the certificates, even when no workflow uses the network. Debian 12 slim
does not have them: add its `ca-certificates` package to your base first.
The Dockerfile has no default base, so a build without a reviewed digest fails:

```sh
docker build --network none \
  --build-arg BASE_IMAGE=<image>@sha256:<digest> \
  --tag flektor-server:local examples/deployment/server
```

The build needs no network once the base image is present. `flektor-server` starts `flektorctl` as its
Host process, so the image contains both. Neither downloads anything at startup.

Two builds from the same inputs have the same files, owners, and modes. Their digests differ because
the last two layers record the time of the build.

## Check it

```sh
bash examples/deployment/server/scripts/smoke-container.sh flektor-server:local
```

The script starts the image with no network, a read-only root filesystem, no capabilities, and a random
token. It runs [`order.json`](order.json), restarts the container, confirms that the first execution is
gone, runs a second order, and expects exit status 0 after `SIGTERM`.

## Run durable servers

[`durable/compose.yaml`](durable/compose.yaml) starts PostgreSQL, applies the migrations once, and then starts
the servers. No port is published: put a TLS proxy on the same network. Prepare a directory with:

| File | Content |
| --- | --- |
| `server.json` | The profile. Start from [`durable/server.json`](durable/server.json) and set your issuer and callers |
| `authority.pem` | The certificate authority of PostgreSQL and, with `caFile`, of the identity provider |
| `database.pem`, `database.key` | A certificate for the host name `postgres`, and its key |
| `database-password` | The PostgreSQL password |

```sh
FLEKTOR_SECRETS=/path/to/directory FLEKTOR_POSTGRES_IMAGE=<image>@sha256:<digest> \
  FLEKTOR_DATABASE_URL='postgres://postgres:<password>@postgres:5432/flektor?sslrootcert=/run/secrets/authority' \
  docker compose --file examples/deployment/server/durable/compose.yaml up --scale server=2
```

This check makes a disposable authority and identity provider, refuses a start before the migration, kills a
server during work, waits for the other one to finish it, and restarts the server and PostgreSQL:

```sh
bash examples/deployment/server/scripts/smoke-durable.sh <server image> <postgres image> <python image>
```

## Run it on Kubernetes

| Manifest | What it runs |
| --- | --- |
| [`volatile.yaml`](kubernetes/volatile.yaml) | One server in memory. A replaced pod loses its executions, so it stays at one replica |
| [`migrate.yaml`](kubernetes/migrate.yaml) | A Job that applies the migrations. Wait for it before the first start and before every upgrade |
| [`durable.yaml`](kubernetes/durable.yaml) | Two servers that share PostgreSQL, a Service, a disruption budget, and a network policy |

Before you apply them, name your image by digest, set your issuer and callers in `server.json`, and create
these objects in the namespace:

| Object | Content |
| --- | --- |
| Secret `flektor-database`, key `url` | The PostgreSQL URL, with `?sslrootcert=/etc/flektor/authority/authority.pem` |
| ConfigMap `flektor-authority`, key `authority.pem` | The certificate authority of PostgreSQL and the identity provider |
| Secret `flektor-admin`, key `token` | A random administration token of at least 64 bytes |

The Service has no public address, and its listeners do not terminate TLS. Give the label
`flektor-client: "true"` to your applications and to the proxy that terminates TLS: the network policy lets
in only those pods. Check that your cluster enforces network policies, because some accept and ignore them.

This check needs a disposable cluster. It replaces, adds, and updates servers under load, stops PostgreSQL
during work, and changes the signing key of the identity provider:

```sh
KUBECONFIG=<file> bash examples/deployment/server/scripts/smoke-kubernetes.sh <postgres image> <python image>
```

### With Helm

[`helm/flektor-server`](helm/flektor-server) renders the same objects from [`values.yaml`](helm/flektor-server/values.yaml).
It needs the same Secret and ConfigMap objects. In durable mode the migration Job runs as a hook before an
install and before an upgrade. `mode=volatile` renders the single server in memory.

```sh
helm install flektor examples/deployment/server/helm/flektor-server \
  --namespace <namespace> --set image=<image>@sha256:<digest>
```

The chart is not published, and no install in a cluster has been tested. A test compares its output with the
manifests.

### If a server does not work

| What you see | What to check |
| --- | --- |
| The pod restarts and never becomes ready | Its log. A missing migration, CA certificate, or secret stops the start with a message |
| `/livez` answers 200 and `/readyz` 503 on every pod | PostgreSQL and the path to it. The servers return without a restart |
| One pod alone stays not ready | The path from that pod to PostgreSQL, then [lost membership](../../../docs/operations/runbooks.md#isolated-host-or-lost-membership) |
| PostgreSQL refuses connections | Each server opens up to 32, and one more to listen. Count one extra server during an update and keep the total below `max_connections` |
| Callers get 401 | The issuer, the audience `flektor.control.v1`, and the clock. A new signing key needs no restart |
| Work is unfinished when a pod stops | This is normal for work longer than the drain. Another server finishes it after the lease expires |

## Run it next to your application

[`compose.yaml`](compose.yaml) starts the server and one client that shares its network namespace.
Create a token of at least 64 bytes that user 65532 can read, then name your application image:

```sh
FLEKTOR_TOKEN_FILE=/path/to/token FLEKTOR_CLIENT_IMAGE=<your image> \
  docker compose --file examples/deployment/server/compose.yaml up
```

The client connects to `http://127.0.0.1:3000` with the same token and the organization `acme`. Never
copy the token into `.build/`: that directory goes into the image build.
