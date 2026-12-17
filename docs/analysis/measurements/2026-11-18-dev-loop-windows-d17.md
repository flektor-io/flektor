# Measurement: DEV-00 D17 Windows current-head rerun (2026-11-18)

- Commit: `f9c2fbcf69bcd4b91b9f4fc4845154053e950066` (dirty: false)
- Toolchain: rustc 1.97.1 (`8bab26f4f`); Cargo 1.97.1 (`c980f4866`); target `x86_64-pc-windows-msvc`; dev profile
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows 11 build 26300
- Protobuf: `C:\ProgramData\anaconda3\Library\bin\protoc.exe`, `libprotoc 33.5`
- Cargo target: `target/dev00-d17-2026-11-18-target` (dedicated)
- Command: `cargo run -p flektor-assemble --locked -- --out target/dev00-d17-2026-11-18-output`
- Phase: after; DEV-00 WP5

| Scenario | Runs | Wall time | Exit | Output |
| --- | ---: | ---: | ---: | --- |
| D17 Windows assembly | 1 | 150.118 s | 0 | Both SDK packages assembled |

The assembler produced 985 sources and 405 resources for `flektor-sdk`, plus 28 sources and 5
resources for `flektor-plugin-sdk`. The checkout was clean at the current implementation commit.
The result confirms the Windows D17 issue is resolved by or before `cab8fae1`; no assembler change
was needed.

The 2026-11-17 clean run at `9fe9bac1` took 147.732 s and produced the same source/resource counts.
This single-run difference is 2.386 s (1.62%) and is not a speed conclusion. A separate full-check
attempt from the shared dirty checkout produced 409 `flektor-sdk` resources before its architecture
guard failed; that dirty result is excluded from this clean session because uncommitted source edits
were present. The dedicated Cargo target was cleaned after the run; the assembled output remains
under the ignored `target/` directory as the artifact for this record.
