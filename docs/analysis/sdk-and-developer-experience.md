# SDKs and first workflow (9, 11)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

The two standalone programs agree on the core task. Before publication, the missing step is connecting the reader from those programs to locally packed dependencies.

## Scope and method

Copied each standalone project into a separate temporary directory. Cargo metadata --offline --format-version 1 exited 101 for missing flektor-sdk. npm install --offline --ignore-scripts --no-audit --no-fund returned ENOTCACHED. These are local cache results only. Neither workflow started. No first-run timing. The environment check found Rust 1.100.1 but failed overall. Avoided a full package rebuild with only 56.1 GB free and a 50 GB reserve.

## What works well

`examples/quickstart/rust/src/main.rs:9`–20 and `examples/quickstart/typescript/src/main.ts:4`–19 load YAML, bind the same explicit scope, register, run order 42 and close. Rust uses Scope and a Result, TypeScript a structured object and finally. Both pass JSON at the workflow boundary. Exercise invalid output shapes separately from successful registration.

[SDK-13](../RFC/RFC-SDK-13-consumer-profiles.md) lines 65–106 records isolated local packages. One Windows Rust embedded build took 275 s and produced 73.1 MB versus 93 s and 2.1 MB for validation. Linux Node packed SDK and runtime were 3.8 and 17.4 MB. Executables and compressed packages are different measures. Remote clients can omit the native payload. The missing local bridge diagnostic is recorded at 121. The server profile is Rust-only.

## Findings

### DX-A01 The candidate quickstarts lead back to contributor setup

P1 · Confirmed · S · No API change.

`docs/getting-started/rust.md:3`–4 and `docs/getting-started/typescript.md:3`–5 redirect to `docs/development/contributor-path.md:6`–15. That path checks tools and later lists workspace tests (55). It does not explain how the standalone manifests resolve the unpublished dependencies (`examples/quickstart/rust/Cargo.toml:7` and `examples/quickstart/typescript/package.json:11`). The Rust example README line 3 immediately recommends cargo run. A clean consumer can stop before seeing any engine error.

Link the existing outside-workspace verifier (`scripts/internal/verify_quickstarts.py:14`–32) with tested prerequisites, artifacts and expected output from both guides. Keep CLI help (`apps/cli/README.md:8`) and the unpublished educational playground (`apps/playground/Cargo.toml:8`–9) separate from the consumer path. Verify on an empty cache with local packages only. Record setup, compile, first successful order and warm repeat separately.

## Already decided or rejected

[SDK-12](../RFC/RFC-SDK-12-typescript-package-footprint.md) already reduced runtime delivery costs. [RELEASE-01](../RFC/RFC-RELEASE-01-version-availability.md) records registry availability. The pending registry is disclosed.

## Open questions

Which clean Windows and Linux builders can record first-run times with the same candidate artifacts?
