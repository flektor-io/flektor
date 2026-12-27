# RFC REL-16 · Prove the Linux sandbox on a recent kernel

**Implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

Production hosting runs a native sidecar only on Linux with delegated cgroups v2 and Landlock ABI 10. See
[plugins](../features/17-plugins.md) and [security](../features/23-security.md). The `Linux sandbox enforcement`
job in [rust-quality.yml](../../.github/workflows/rust-quality.yml) has the tests for that boundary, but no computer
of this project could run them:

| Environment | Landlock ABI | Result |
| --- | --- | --- |
| GitHub `ubuntu-24.04` runner, 2026-12-24 | 8 | Nine tests fail with `Landlock ABI 10 is required, found 8`, and the job stops |
| Docker Desktop on macOS, kernel 7.0.14 | 8 | Not sufficient |
| Fedora 45, kernel 7.2.11 | 10 | Sufficient |

The table shows the state before this work. The job is not a required check. On a kernel older than ABI 10 it now
runs the enforcement tests in a virtual machine, and the other tests on the runner.

## Starting point

- **First task** — None. Both architectures, the hosted virtual machine, and the x32 rule have a record below.
- **Required inputs** — A clone of `main` that contains this file. No earlier session is necessary.
- **Budget** — Zero additional charges. Use a free virtual machine program and a free Linux distribution.

## Proposed work

1. Run the commands of the CI job in a Fedora 45 virtual machine on Linux arm64. Done, see the record below.
2. Repeat them on Linux x64 with a native x64 processor. Done, see the record below.
3. Run the enforcement tests directly on the runner when its kernel has Landlock ABI 10. Done. No change is necessary
   when hosted runners get that kernel.
4. Start a virtual machine with a recent kernel in the same job when the runner is older, so that each change gets x64
   evidence. Done in [landlock-vm](../../.github/actions/landlock-vm/action.yml). The first hosted run passed, see the record below.

The virtual machine uses the Fedora Cloud image that
[image.env](../../.github/actions/landlock-vm/image.env) pins by digest, and it has no network access. Fedora moves old
releases to its archive. When the download fails for that reason, change the address and the digest together.

The two architectures need separate evidence. Landlock and cgroups have the same behavior on both. The seccomp filter
does not: system call numbers are different, and x86_64 also has the x32 numbers, which the filter must refuse.

## Procedure for Linux x64

### 1. Prepare the virtual machine

WSL2 is not sufficient unless its kernel reports ABI 10. Use Hyper-V (Windows Pro) or VirtualBox (Windows Home) with:

- the network installer `Fedora-Server-netinst-x86_64-45-1.4.iso` (1.2 GB) from the
  [Fedora 45 x86_64 directory](https://dl.fedoraproject.org/pub/fedora/linux/releases/45/Server/x86_64/iso/).
  Compare its SHA-256 with the `CHECKSUM` file in the same directory;
- 8 virtual processors, 12 GB of memory, and 40 GB of disk. The arm64 run used less than 4 GB of disk;
- a user that can run `sudo` without a password during the tests, and no shared folders. In Hyper-V, use a
  generation 2 machine with the secure boot template `Microsoft UEFI Certificate Authority`.

The multiuser tests create and remove local users named `flektor-sec-attacker-*`. Use a disposable machine.

### 2. Install the tools

```bash
sudo dnf install -y gcc gcc-c++ make cmake perl pkgconf-pkg-config openssl-devel \
  protobuf-compiler protobuf-devel git util-linux procps-ng shadow-utils clang acl
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.100.1
. "$HOME/.cargo/env"
git clone https://github.com/flektor-io/flektor.git && cd flektor
```

### 3. Check the kernel before the tests

Stop if the last line is less than 10. Install the kernel updates of Fedora 45, start again, and repeat the check.

```bash
uname -rm
stat -fc %T /sys/fs/cgroup
python3 -c 'import ctypes; print("landlock abi", ctypes.CDLL(None).syscall(444, None, ctypes.c_size_t(0), ctypes.c_uint(1)))'
```

The number 444 is `landlock_create_ruleset`. The file system must be `cgroup2fs`.

### 4. Delegate the cgroup

This is the same setup as [delegate-cgroups](../../.github/actions/delegate-cgroups/action.yml). It is lost at each
restart.

```bash
root=/sys/fs/cgroup
unshare --user --map-root-user --net -- true && echo "user namespaces available"
sudo sh -c "echo '+cpu +memory +pids' > $root/cgroup.subtree_control"
sudo mkdir -p $root/flektor
sudo sh -c "echo '+cpu +memory +pids' > $root/flektor/cgroup.subtree_control"
sudo chown -R "$(id -u):$(id -g)" $root/flektor
sudo chown "$(id -u):$(id -g)" $root/cgroup.procs
export FLEKTOR_PLUGIN_CGROUP_ROOT=$root/flektor
```

### 5. Run the tests

Run every command, also after a failure. The CI job stops at the first one, and that hid two defects.

```bash
cargo test -p flektor-plugin-sdk --locked --features security-test-support --test sandbox_linux_kernel_capabilities -- --nocapture
cargo test -p flektor-plugin-sdk --locked --features sandbox-linux --lib -- --ignored --nocapture
FLEKTOR_SECURITY_MULTIUSER=1 cargo test -p flektor-sdk --features plugin-host --locked --test multiuser_fixture -- --nocapture
FLEKTOR_SECURITY_MULTIUSER=1 RUST_TEST_THREADS=1 cargo test -p flektor-sdk --features plugin-host --locked --test sidecar_private_lifecycle -- --nocapture
cargo test -p flektor-host --features ingress-http,security-test-support --locked --test ingress_http_github
cargo test -p flektor-plugin-sdk --locked --all-features
getent passwd | grep flektor-sec-attacker
```

The last command must print nothing.

### 6. Prove that the probes can fail

A denial test is evidence only if the same operation succeeds without the sandbox. Both commands must **fail** with
`was unexpectedly allowed`:

```bash
name=sandbox_linux::tests::linux_integration::sandbox_probe_child
for probe in udp non-stream-families; do
  FLEKTOR_SEC02_SANDBOX_PROBE=$probe cargo test -p flektor-plugin-sdk --locked --features sandbox-linux --lib -- --exact $name --nocapture
done
```

### 7. Read the x32 result

`x32_socket_numbers_are_denied_on_x86_64_when_supported_by_the_kernel` exists only on x64. It passes with the text
`skip: kernel does not accept x32 socket syscalls` when the kernel has no x32 support. Record that text: the x32 rule
is then not exercised, and the result must say so.

The Fedora 45 kernel does not accept x32 numbers, and the Ubuntu 26.10 kernel is built without `CONFIG_X86_X32_ABI`.
To exercise the rule, use a kernel that has the option, as in the last record below.

## Acceptance and evidence

Record in this file, for each architecture: the commit, the processor, `uname -r`, the Landlock ABI, and the number of
tests that passed, failed, and were ignored for each command. A command that ran zero tests is not evidence. The RFC is
complete when both architectures have a record with no failure, and the launch table in
[OSS-20](RFC-OSS-20-launch.md) names it.

## Failure and recovery

Do not lower the required ABI, and do not change a test to make it pass on an older kernel. If a denial test fails in a
supported kernel, treat it as a possible security defect: follow [the security policy](../../SECURITY.md), do not
open a public issue, and keep the isolated profile unannounced. If the machine cannot be prepared, the x64 result
stays pending.

## Implementation record (December 2026)

### Linux arm64, 2026-12-24

Fedora 45 Cloud, kernel `7.2.11-300.fc45.aarch64`, Landlock ABI 10, SELinux enforcing, Rust 1.100.1. The virtual machine
ran on an Apple M5 Pro with Lima 2.3.1, 8 processors, 12 GB of memory, and no shared folders.

| Command | Result |
| --- | --- |
| Kernel capabilities | 1 passed. cgroups v2 with `cpu`, `memory`, and `pids` delegated |
| Ignored sandbox enforcement tests | 10 passed, in six consecutive runs |
| Multiuser fixture | 1 passed |
| Private sidecar lifecycle | 4 passed |
| GitHub replay fixtures | 20 passed |
| Plugin SDK, all features | 134 passed, 10 ignored. The ignored tests are the ten above |
| Probes without the sandbox | UDP, netlink, and signal probes fail, as expected |

The first run found four defects, all in the tests:

- Six probe tests passed without a check. The parent test started its child with a wrong test name, so the child ran
  zero tests and exited with success. The parent now fails unless the child runs one test.
- The enforcement tests did not compile on arm64, because they imported a constant that exists only on x86_64.
- `sidecar_private_lifecycle` did not compile with the features of the CI command, on any Linux architecture, because
  `sysinfo` was not a development dependency.
- The Unix socket probe used an absolute path longer than the socket address limit. This was hidden by the first defect.

No defect was found in the sandbox. Earlier passing results of those six tests are not evidence.

### Linux x64, 2026-12-24

Commit `e0f9d303f8d98c362f33eeba25a79524ee556807` on `integration/v0.1.0`, because `main` did not contain this file.
Fedora Server 45, kernel `7.2.11-300.fc45.x86_64`, Landlock ABI 10, SELinux enforcing, Rust 1.100.1. The generation 2
Hyper-V machine ran on an AMD Ryzen 7 7700X with 8 virtual processors, 12 GB of memory, secure boot, and no shared
folders.

| Command | Result |
| --- | --- |
| Kernel capabilities | 1 passed, 0 failed, 0 ignored. cgroups v2 with `cpu`, `memory`, and `pids` delegated |
| Ignored sandbox enforcement tests | 11 passed, 0 failed, 0 ignored, in seven consecutive runs. The x32 test passed with a skip |
| Multiuser fixture | 1 passed, 0 failed, 0 ignored |
| Private sidecar lifecycle | 4 passed, 0 failed, 0 ignored |
| GitHub replay fixtures | 20 passed, 0 failed, 0 ignored |
| Plugin SDK, all features | 134 passed, 0 failed, 11 ignored. The ignored tests are the eleven above |
| Remaining `flektor-sec-attacker-*` users | None |
| Probes without the sandbox | `udp` and `non-stream-families` fail with `was unexpectedly allowed`, as expected |

The x32 test printed `skip: kernel does not accept x32 socket syscalls (Function not implemented (os error 38))`. The
x32 rule was therefore not exercised against a kernel that accepts those numbers. Only the unit test
`socket_filter_preserves_unrestricted_policy_and_denies_x32_syscalls`, which compares the generated filter
instructions, covers it.

The first builds used two target directories at the same time. The tests ran one command at a time. No defect was
found, and no test or requirement was changed.

### Virtual machine of the CI job, 2026-12-26

The script of the job ran in an `ubuntu:24.04` container on the Apple M5 Pro, with QEMU emulation of x64 instead of KVM.
The guest was Fedora Cloud 45, kernel `7.2.11-300.fc45.x86_64`, Landlock ABI 10, and the run took 77 seconds.

| Check | Result |
| --- | --- |
| Kernel capabilities | 1 passed. cgroups v2 with `cpu`, `memory`, and `pids` delegated |
| Ignored sandbox enforcement tests | 11 passed, 0 failed, 0 ignored |
| Required ABI set to 11 | The script fails, as expected |
| Image with a different digest | The script fails and removes the image, as expected |

### Hosted runner with KVM, 2026-12-26

Commit `e70a1ece145cf127f998b358b176e6a2ef254a36`, `Linux sandbox enforcement` job on `ubuntu-24.04`, 4 minutes and
59 seconds in total. The runner reported Landlock ABI 8, so the job started the virtual machine: Fedora Cloud 45, kernel
`7.2.11-300.fc45.x86_64`, Landlock ABI 10.

| Check | Result |
| --- | --- |
| Ignored sandbox enforcement tests | 11 passed, 0 failed |
| Image cache | Saved for the next run |

### x32 rule on a kernel with x32 support, 2026-12-27

Commit `34b072099d9d0ec035cfb758b0c60e91f8264736`. The guest was the Ubuntu 26.10 cloud image for x64, SHA-256
`6a412b880c4ba62ce0a4834eebaf62dcc922471f186198871694284799e18680`, with a kernel built from the Ubuntu
`linux-source-7.3.0_7.3.0-10.10` package, SHA-256
`becefccd4560e96bcf9e7f0aba9ef830e2734a8db601c0a3f5c921582e1c726a`. Neither Fedora 45 nor Ubuntu 26.10 enables x32, so
this kernel is not a distribution binary. QEMU 8.2.2 emulated the x64 processor (`-accel tcg -cpu max`, 4 processors,
4 GB of memory) on a host without KVM. The guest reported `7.3.0 x86_64` and Landlock ABI 11.

The kernel configuration was `x86_64_defconfig` and `kvm_guest.config`, built with GCC 13.3.0, with these changes:

```bash
./scripts/config -e X86_X32_ABI -e SECURITY -e SECURITYFS -e SECURITY_NETWORK -e SECURITY_PATH \
  -e SECURITY_LANDLOCK --set-str LSM "landlock,yama" -e SECCOMP -e SECCOMP_FILTER -e CGROUPS -e MEMCG \
  -e CGROUP_PIDS -e CGROUP_SCHED -e FAIR_GROUP_SCHED -e CFS_BANDWIDTH -e CPUSETS -e USER_NS -e NET_NS -e PID_NS \
  -e VIRTIO_BLK -e VIRTIO_NET -e VIRTIO_PCI -e EXT4_FS -e VFAT_FS -e NLS_CODEPAGE_437 -e NLS_ISO8859_1 \
  -e DEVTMPFS -e DEVTMPFS_MOUNT -e TMPFS -e UNIX_DIAG -e PACKET -e ISO9660_FS -e IPV6 -d DEBUG_INFO -d WERROR
make olddefconfig bzImage
```

A local copy of [run.sh](../../.github/actions/landlock-vm/run.sh) booted that kernel with `-kernel`, added the x32
and control commands below. No test was changed.

| Check | Result |
| --- | --- |
| Kernel capabilities | 1 passed, 0 failed, 0 ignored. cgroups v2 with `cpu`, `memory`, and `pids` delegated |
| Ignored sandbox enforcement tests | 11 passed, 0 failed, 0 ignored |
| x32 test alone, with `--nocapture` | 1 passed in each of three runs, with no skip text |
| x32 probe without the sandbox | Fails with `x32 socket syscall was allowed`, as expected |
| `udp` and `non-stream-families` probes without the sandbox | Fail with `was unexpectedly allowed`, as expected |

The x32 rule is therefore exercised: the kernel accepts the x32 `socket` number without the sandbox and the sidecar
filter denies it. This run covers only the commands in the table. The other commands of the procedure have their
record on the Fedora 45 kernel.
