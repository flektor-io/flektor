# ARCH-01 cold consumer builds (2026-12-06)

## Result

All four cold consumer commands passed. The measurements complete ARCH-01 WP6. They are recorded
as observations only; this run does not establish a performance improvement over the pre-migration
baseline.

| Profile | Command | Wall | User CPU | System CPU |
| --- | --- | ---: | ---: | ---: |
| Default | `cargo check --lib` | 19.78 s | 36.24 s | 5.37 s |
| Default | `cargo build --lib` (debug) | 31.11 s | 65.46 s | 7.07 s |
| Authoring | `cargo check --lib` | 19.32 s | 36.48 s | 5.07 s |
| Authoring | `cargo build --lib` (debug) | 30.89 s | 65.03 s | 7.02 s |

The SDK's default feature set is `authoring`, so the default and explicit `authoring` consumer
manifests resolve to the same feature graph. Small timing differences between the rows are run
variation, not a profile comparison.

## Environment and method

- Apple Silicon, 18 logical CPUs, 48 GiB RAM, macOS, target `aarch64-apple-darwin`.
- Source revision `2c0a1f32dc53ed442a87378c89fa09dba49b6a1e`; the working-tree changes during the
  runs were limited to inventory and script files, with no Rust source changes.
- `rustc 1.97.1 (8bab26f4f 2026-07-14)` and Cargo `1.97.1 (c980f4866 2026-06-30)`.
- A scratch consumer depended directly on the local `sdk/rust` package and contained an empty
  library target. Its lockfile was generated offline; Cargo locked 196 packages.
- Each command used an empty `CARGO_TARGET_DIR`, `CARGO_NET_OFFLINE=true`, and
  `CARGO_BUILD_JOBS=4`. The target directory was cleaned before each run. Four jobs limited memory
  and CPU pressure while a separate performance worktree was in use.
- Each measurement ran as
  `/usr/bin/time -p rustup run 1.97.1 cargo <check|build> --offline --locked --manifest-path <consumer>/Cargo.toml --lib`.
  The table reports the timer's `real`, `user`, and `sys` results.

## Limits

Peak RSS was not captured. An initial `/usr/bin/time -l` attempt ran `cargo check` successfully but
the timing wrapper exited with `sysctl kern.clockrate: Operation not permitted`; the sandbox blocks
that query. All four cold commands were rerun successfully with `/usr/bin/time -p`.

The historical assembled-SDK measurements in
[the library adoption review](../comprehensive-review/library-adoption-and-publication.md) used the
same recorded hardware and Rust toolchain, but measured a different package graph and did not use
this run's four-job cap. Consequently, these numbers must not be used to claim a before/after
build-time or memory improvement. No memory comparison is available.
