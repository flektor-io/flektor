# ARCH-01: Real Cargo packages instead of source owners and the SDK assembler

**Outcome:** Implemented.

**Context:** **Owner decision (2026-11-29):** publish ordinary Cargo packages and retire the assembler, #[path] source sharing, and include!("mod.rs") crate roots. The original review found that flektor-host-api compiled domain and port sources through #[path], flektor-domain and flektor-ports were re-export packages, and the assembler folded about 60 private packages into one SDK artifact. Those measurements describe the pre-migration baseline, not the resulting package build time.

**Decision:** Complete (2026-12-06; full-suite validation remains deferred at the user's direction not to run documentation checks). WP1–WP6 are complete. The cold consumer-build measurements are recorded in the ARCH-01 measurement.

**Evidence:** Remove scripts/assemble, its coverage component, and the SDK internal-symbol allowlist; keep API baselines per published crate. Registry publication remains a release-owner action under REL-00 and is not part of this implementation RFC.

**Consequences:** The published crate set changes; acceptable for 0.x before the first release or in a minor release afterwards. The package split permits units to compile in parallel, but the current measurements do not establish a comparative build-time or peak-memory improvement.

**Source:** [`docs/RFC/RFC-ARCH-01-cargo-package-model.md`](../../RFC/RFC-ARCH-01-cargo-package-model.md). **Related commit:** ["bf5a4291eeec"](https://github.com/flektor-io/flektor/commit/bf5a4291eeecb6d64ab449c75c18f1c28eed14a6).
