# Local server image

This example puts `flektor-server` in an image and runs one order without a network. It is a **local
evaluation**, not a released product: no image is published, and the server is not in the release
scope. [ADR 0004](../../../docs/architecture/adr-0004-server-product.md) explains what a released server
still needs.

## What it can do

| | |
| --- | --- |
| Storage | Memory only. A restart loses every execution. |
| Clients | Only containers that share its network namespace, such as a sidecar |
| Target tested | `linux/amd64` with glibc |
| Durable execution | Not available. Embed the SDK in an application, as the [production guide](../../../docs/guides/production.md) describes. |

The server refuses any listener outside loopback. Publishing a port with `--publish` therefore does not
reach it, and this image has no PostgreSQL profile. Do not work around either limit with a proxy: a
single static token is not enough for a public listener.

## Build the image

Build the two binaries on Linux with glibc, from the repository root:

```sh
cargo build --release --locked -p flektor-app-cli --bin flektor-server --bin flektorctl
bash examples/deployment/server/scripts/stage-artifacts.sh target/release
```

The second command copies the binaries, the license, and the third-party notices to `.build/` and writes
their checksums. The image build checks them and stops if a file changed.

Choose a base image with glibc 2.36 or newer and `libgcc`, such as Debian 12 slim, and pin it by
digest. The Dockerfile has no default base, so a build without a reviewed digest fails:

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

## Run it next to your application

[`compose.yaml`](compose.yaml) starts the server and one client that shares its network namespace.
Create a token of at least 64 bytes that user 65532 can read, then name your application image:

```sh
FLEKTOR_TOKEN_FILE=/path/to/token FLEKTOR_CLIENT_IMAGE=<your image> \
  docker compose --file examples/deployment/server/compose.yaml up
```

The client connects to `http://127.0.0.1:3000` with the same token and the organization `acme`. Never
copy the token into `.build/`: that directory goes into the image build.
