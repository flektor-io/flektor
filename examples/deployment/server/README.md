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
| Target tested | `linux/amd64` with glibc | `linux/amd64` with glibc |

Local mode refuses any listener outside loopback, so `--publish` does not reach it. Do not work around that
with a proxy: a single static token is not enough for a public listener. Use a
[server profile](../../../docs/features/21-configuration-and-deployment.md#server-profile) instead.

## Build the image

Build the two binaries on Linux with glibc, from the repository root:

```sh
cargo build --release --locked -p flektor-app-cli --bin flektor-server --bin flektorctl
bash examples/deployment/server/scripts/stage-artifacts.sh target/release
```

The second command copies the binaries, the license, and the third-party notices to `.build/` and writes
their checksums. The image build checks them and stops if a file changed.

Choose a base image with glibc 2.36 or newer and `libgcc`, such as Debian 12 slim, and pin it by
digest. Profile mode also needs CA certificates in the base; Debian slim does not have them.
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

## Run it next to your application

[`compose.yaml`](compose.yaml) starts the server and one client that shares its network namespace.
Create a token of at least 64 bytes that user 65532 can read, then name your application image:

```sh
FLEKTOR_TOKEN_FILE=/path/to/token FLEKTOR_CLIENT_IMAGE=<your image> \
  docker compose --file examples/deployment/server/compose.yaml up
```

The client connects to `http://127.0.0.1:3000` with the same token and the organization `acme`. Never
copy the token into `.build/`: that directory goes into the image build.
