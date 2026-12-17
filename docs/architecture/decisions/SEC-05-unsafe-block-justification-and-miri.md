# SEC-05: Per-block unsafe justification and Miri for the C ABI bridge

**Outcome:** Implemented.

**Context:** At the review baseline, each of the 13 exported unsafe extern "C" functions in ffi.rs had a # Safety section, but the file contained 69 unsafe { ... } blocks without a local // SAFETY: justification. Neither clippy::undocumented_unsafe_blocks nor clippy::multiple_unsafe_ops_per_block was enabled, and Miri was not used.

**Decision:** Complete 2026-12-05. Both unsafe owners enforce local safety comments and single-operation blocks; the socket-free FFI subset is configured to run under Miri in CI. Exact-SHA Miri and Linux sandbox evidence remain pending CI.

**Evidence:** **WP1 complete:** both lints pass for flektor-app-loopback with default features and with test-session; focused Linux-owner lint execution is pending Ubuntu CI because this checkout is on macOS and has no Linux Rust target. **WP2 complete:** existing write_buffer, OwnedBuffer, BridgeSession, and lifecycle helpers keep pointer, buffer, and handle checks callable without starting a Host. Socket- and thread-based tests are excluded under Miri. **WP3 complete:** the Rust quality workflow installs nightly Miri, builds its sysroot, and runs cargo +nightly miri test --locked -p flektor-app-loopback --lib ffi. Local FFI tests ran 18 cases: 15 passed; three socket-dependent cases failed because this sandbox denies…

**Consequences:** None.

**Source:** [`docs/RFC/RFC-SEC-05-unsafe-block-justification-and-miri.md`](../../RFC/RFC-SEC-05-unsafe-block-justification-and-miri.md). **Related commit:** ["12888eb1e456"](https://github.com/flektor-io/flektor/commit/12888eb1e456403ae55189f01d42434ee17ac5a3).
