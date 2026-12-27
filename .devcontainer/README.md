# Development container

The development container provides a reproducible Linux environment for repository checks across
Rust and the supported SDK toolchains. It mounts the checkout at `/workspace`; its post-create hook
fetches locked Rust dependencies and verifies the installed tools.

## Owns

- The pinned development image, toolchain versions, and Dev Container configuration.
- The container workspace mount and initial dependency/tool validation.

## Depends on

- A Docker-compatible container runtime and a Dev Containers client.
- The Rust, Node.js, Bun, Go, Python, and JVM distributions pinned in `Dockerfile`.
- Repository validation commands maintained by `scripts/check.sh`.

## Does not own

- CI workflow policy, release publication, or production deployment.
- The definition of validation suites, which remains in `scripts/check.sh` and its helpers.
- Changes to the developer's host toolchain or Docker daemon configuration.
