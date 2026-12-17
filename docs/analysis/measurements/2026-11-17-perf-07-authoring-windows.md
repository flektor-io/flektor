# Measurement: PERF-07 Windows authoring profile (WP1)

- Commit: `a02801893cd28e06991422918924d4b5e339d806` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `graph` and `authoring`, normal dependency edges, lockfile enabled
- Phase: after

## Commands

```powershell
python3 scripts/internal/check_sdk_product_profiles.py
cargo +1.97.1 test -p flektor-sdk --no-default-features --features authoring --test authoring_profile_parity --locked
cargo +1.97.1 test -p flektor-sdk --no-default-features --features graph --test authoring_profile_parity --locked
./scripts/check.sh sdk-features
```

## Dependency footprint

| Profile | Unique package names | `sysinfo` |
| --- | ---: | --- |
| `graph` | 199 | present |
| `authoring` | 123 | absent |
| Reduction | 76 (38.19%) | — |

The count uses the product-profile checker's unique `name vX.Y.Z` entries. This measures the
consumer dependency closure, not a linked binary or `.crate` archive size. The `authoring` parity
test passed 1/1 and the `graph` parity test passed 1/1; both compare structural reports for the same
authoring fixtures against the committed golden.

`./scripts/check.sh sdk-features` passed the common SDK contract check, all individual feature
profiles (including `authoring`), and both parity tests. Its final all-features check failed while
building `openssl-sys`: Perl failed in OpenSSL `Configure` for `VC-WIN64A`, and Cargo exited 101.
That Windows toolchain failure does not change the measured profile counts. The assembled package
check and API snapshots remain pending because the assembler exits at D17; see the WP0 Windows
record and the RFC status.

Verdict: `authoring` meets the RFC's 35% dependency-closure reduction target on Windows.
