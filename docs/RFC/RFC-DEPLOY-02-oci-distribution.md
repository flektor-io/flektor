# RFC DEPLOY-02 · Package reproducible server images and Compose examples

**Proposed · P2 · Server packaging and deployment**

## Context and problem

Flektor can be embedded in an application. The existing
[TypeScript service example](../../examples/deployment/typescript-service/README.md)
packages a Node application with a managed process. A standalone server image has a
different entry point, lifecycle and support matrix. [The release guide](../../RELEASE.md)
already describes signed inventory evidence. A native SDK target does not automatically
qualify as a supported server image target.

## Starting point and prerequisites

**First task** — Stage a local image from verified server artifacts.

- Use the selected server binary and tested lifecycle from [DEPLOY-01](RFC-DEPLOY-01-server-product.md).
- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Define the server image inputs, supported OS and architectures, minimal runtime
   libraries, writable paths and non-root identity. Pin base and server artifacts by
   digest. Verify provenance before staging. Do not download providers or native
   dependencies at startup. Keep build secrets out of build layers and metadata.
2. Build a local OCI image with the server as the signal-receiving process. Provide
   explicit startup, readiness and shutdown behavior, bounded logs and a read-only
   filesystem test. Include license notices, software bill of materials and checksums.
3. Add separate local Compose examples for volatile execution and a compatible
   PostgreSQL instance with persistent data. Run checksummed migrations explicitly
   as a one-shot operation before durable startup. Avoid public default port exposure.
4. Record per-architecture smoke evidence, image digest and release compatibility.
   Keep application-specific worker images separate from the server image.

## Acceptance criteria

Build twice from the same inputs and explain digest differences. Test offline startup,
secret injection, invalid artifact rejection, one order, SIGTERM and restart for each
advertised target. Verify volatile loss is documented and durable recovery preserves
identity. Measure image size, cold start and memory with a declared workload.

## Scope and rollback

Keep images local until signing, registry access and release promotion are authorized.
Retain the previous digest and a tested schema-compatible rollback. Do not replace the
existing TypeScript application example.

## Verification and handoff

Use isolated local environments and the owning application or Host tests. For Rust
edits run `bash ./scripts/check.sh fast <package>` and focused tests. Capture fixture
versions and cleanup outcomes. Rendered configuration alone cannot prove runtime behavior.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
