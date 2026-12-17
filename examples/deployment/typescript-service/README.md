# TypeScript service container

This runnable example embeds the published TypeScript SDK in a Node HTTP service. It uses process
isolation, stages the current SDK package and Linux service runtime from this checkout, and serves
one delayed workflow so the shutdown smoke can observe an accepted run drain.

## Build the image

Build on Linux with glibc on the architecture you want to run. The repository toolchain requires
Rust 1.95 or newer, the pinned workspace toolchain, Bun 1.4.5, Node 22.13 or newer, `protoc`,
`wasm-bindgen-cli` 0.2.130, Binaryen 133, and Docker. The artifact helper runs the repository's
source-to-package flow; it does not hand-edit SDK outputs.

```sh
python3 examples/deployment/typescript-service/scripts/prepare-image-artifacts.py
docker buildx build --load \
  --platform linux/amd64 \
  --build-arg FLEKTOR_TARGET_TRIPLE=x86_64-unknown-linux-gnu \
  --tag flektor-typescript-service:local \
  examples/deployment/typescript-service
```

On a native ARM64 Linux host, use `--platform linux/arm64` and
`--build-arg FLEKTOR_TARGET_TRIPLE=aarch64-unknown-linux-gnu`. The Dockerfile installs the SDK tarball
created from this checkout, omits the optional platform package, and runs
`npx flektor runtime prepare --profile service --target <triple> --output /opt/flektor/runtime`.
The CLI verifies the image-build asset against the SDK manifest. The runtime image keeps this
directory read-only and uses the writable cache only to extract and verify the runtime archive.

## Run and stop it

The service listens on port 3000. `POST /run/delayed-approval` accepts a JSON body, while `GET /livez`
and `GET /readyz` expose process liveness and application readiness. For a local smoke, mount a
writable cache and send a request before stopping the container:

```sh
docker run --detach --name flektor-service \
  --read-only \
  --tmpfs /var/cache/flektor:rw,nosuid,nodev,size=512m,uid=1000,gid=1000 \
  --tmpfs /tmp:rw,nosuid,nodev,size=64m,uid=1000,gid=1000 \
  --publish 3000:3000 \
  --env FLEKTOR_SERVICE_TOKEN=local-example-token \
  flektor-typescript-service:local
curl --fail --header 'Authorization: Bearer local-example-token' \
  --header 'Content-Type: application/json' \
  --data '{"orderId":"local-smoke"}' \
  http://127.0.0.1:3000/run/delayed-approval
docker stop --time 45 flektor-service
docker logs flektor-service
docker rm flektor-service
```

When the token is configured, `POST /run/:workflow` requires it; readiness probes remain
unauthenticated. The example defaults to no token for local development. It accepts only the workflow
registered at startup and limits request bodies to 64 KiB. Readiness changes to `503` as soon as
shutdown starts. `FLEKTOR_SERVICE_DRAIN_TIMEOUT_MS` defaults to 10 seconds and is capped at 30 seconds
to fit the example's 45-second Kubernetes termination grace period; the SDK Host close timeout is 5
seconds.

## Kubernetes

Create the Secret out of band, then apply the Deployment and Service:

```sh
kubectl create secret generic flektor-service-secrets \
  --from-literal=bearer-token='replace-with-a-secret-value'
kubectl apply -f examples/deployment/typescript-service/deployment.yaml
```

The manifest uses a non-root UID, a read-only root filesystem, and writable `emptyDir` volumes for
the Flektor cache and `/tmp`. The five-second `preStop` delay and 45-second pod grace period leave
time for the ten-second application drain and the Host's five-second close deadline. Kubernetes
reads the service token from the Secret reference; do not commit secret values.

CPU and memory settings use PERF-10's 2-vCPU/4-GiB reference and 4-vCPU/8-GiB ceiling as initial
values. PERF-10 did not meet its adoption target, so these are not capacity guarantees. Measure the
actual workload and size each deployment from its own results. The benchmark evidence is recorded in
[`PERF-10`](../../../../docs/RFC/RFC-PERF-10-large-workflow-stateless-benchmark.md) and
[`the WP10 reference cell`](../../../../docs/analysis/measurements/2026-12-02-perf-10-wp10-reference-cell.md).
The 30-minute service-profile campaign and its target misses are recorded in
[`SDK-05`](../../../../docs/RFC/RFC-SDK-05-service-runtime-profile.md).

## CI reproduction

The repository workflow builds the current SDK and the native image for x86-64 and ARM64 Linux,
starts each image without network access, sends a run, sends `SIGTERM` while that run is active, and
checks that the run succeeds and the process exits within its grace period:

```sh
bash examples/deployment/typescript-service/scripts/smoke-container.sh flektor-typescript-service:ci
```
