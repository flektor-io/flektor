use std::env;
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::os::fd::RawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::net::TcpListener;
use tokio::process::Command;
use uuid::Uuid;

#[cfg(target_arch = "x86_64")]
use super::X32_SYSCALL_BIT;
use super::{
    CgroupDirectory, CgroupLimits, FileDescriptor, Generation, LandlockRuleset,
    PreparedEnforcement, ProcessId, ProcessSecurity, REQUIRED_LANDLOCK_ABI, SHELL_SOCKET_POLICY,
    SIDECAR_SOCKET_POLICY, SocketPolicy,
};

struct TestWorkspace {
    root: PathBuf,
    working: PathBuf,
    outside: PathBuf,
}

impl TestWorkspace {
    fn new(name: &str) -> io::Result<Self> {
        let root = env::temp_dir().join(format!(
            "flektor-linux-enforcement-{name}-{}",
            Uuid::new_v4()
        ));
        let working = root.join("working");
        let outside = root.join("outside");
        fs::create_dir_all(&working)?;
        fs::create_dir_all(&outside)?;
        Ok(Self {
            root,
            working,
            outside,
        })
    }

    fn cgroup_root(&self) -> io::Result<PathBuf> {
        let root = self.root.join("cgroups");
        fs::create_dir(&root)?;
        fs::write(root.join("cgroup.controllers"), "cpu memory")?;
        fs::write(root.join("cgroup.subtree_control"), "+cpu +memory")?;
        Ok(root)
    }
}

impl Drop for TestWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn memory_limits_are_converted_without_overflow() {
    // Arrange
    let one_megabyte = 1024 * 1024;

    // Act
    let normal = CgroupLimits::new(512, 100).memory_bytes();
    let zero = CgroupLimits::new(0, 100).memory_bytes();
    let overflow = CgroupLimits::new(u64::MAX, 100).memory_bytes();

    // Assert
    assert_eq!(normal.map_err(|error| error.kind()), Ok(512 * one_megabyte));
    assert_eq!(
        zero.map_err(|error| error.kind()),
        Err(ErrorKind::InvalidInput)
    );
    assert_eq!(
        overflow.map_err(|error| error.kind()),
        Err(ErrorKind::InvalidInput)
    );
}

#[test]
fn cpu_quota_uses_the_fixed_cgroup_period() {
    // Arrange
    let expected_period = 100_000;

    // Act
    let one_cpu = CgroupLimits::new(64, 100).cpu_quota_us();
    let ten_cpus = CgroupLimits::new(64, 1_000).cpu_quota_us();
    let zero = CgroupLimits::new(64, 0).cpu_quota_us();

    // Assert
    assert_eq!(one_cpu.map_err(|error| error.kind()), Ok(expected_period));
    assert_eq!(
        ten_cpus.map_err(|error| error.kind()),
        Ok(expected_period * 10)
    );
    assert_eq!(
        zero.map_err(|error| error.kind()),
        Err(ErrorKind::InvalidInput)
    );
}

#[test]
fn controller_tokens_accept_enabled_and_available_values() {
    // Arrange
    let available = "cpuset cpu memory";
    let enabled = "cpuset +cpu +memory";

    // Act
    let available_cpu = CgroupDirectory::has_controller(available, "cpu");
    let enabled_memory = CgroupDirectory::has_controller(enabled, "memory");
    let missing_io = CgroupDirectory::has_controller(available, "io");

    // Assert
    assert!(available_cpu);
    assert!(enabled_memory);
    assert!(!missing_io);
}

#[test]
fn missing_cgroup_root_is_rejected() {
    // Arrange
    let root = Path::new("/flektor/cgroup-root-that-does-not-exist");

    // Act
    let result = CgroupDirectory::validate_root(root, false);

    // Assert
    assert_eq!(
        result.map_err(|error| error.kind()),
        Err(ErrorKind::NotFound)
    );
}

#[test]
fn shell_cgroup_enforces_the_process_limit_and_requires_the_pids_controller() {
    // Arrange
    let workspace = TestWorkspace::new("shell-process-limit").expect("test workspace");
    let root = workspace.cgroup_root().expect("cgroup root");
    fs::write(root.join("cgroup.controllers"), "cpu memory pids").expect("available controllers");
    fs::write(root.join("cgroup.subtree_control"), "+cpu +memory").expect("enabled controllers");
    let limits = CgroupLimits::new(64, 100)
        .with_processes(17)
        .expect("positive process limit");

    // Act
    let validation = CgroupDirectory::validate_root(&root, true);
    let enabled_controllers = fs::read_to_string(root.join("cgroup.subtree_control"))
        .expect("enabled controllers after validation");

    // Assert
    assert!(validation.is_ok());
    assert!(CgroupDirectory::has_controller(
        &enabled_controllers,
        "pids"
    ));
    assert_eq!(limits.max_processes, Some(17));
}

#[test]
fn cgroup_event_counters_detect_process_and_memory_limit_violations() {
    // Arrange
    let no_violations = "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n";
    let memory_violation = "low 0\nhigh 0\nmax 1\noom 1\noom_kill 1\n";
    let process_violation = "max 2\n";

    // Act
    let no_memory_violation =
        Generation::event_count_exceeded(no_violations, &["max", "oom", "oom_kill"]);
    let memory_exceeded =
        Generation::event_count_exceeded(memory_violation, &["max", "oom", "oom_kill"]);
    let processes_exceeded = Generation::event_count_exceeded(process_violation, &["max"]);

    // Assert
    assert!(!no_memory_violation.expect("valid memory event counters"));
    assert!(memory_exceeded.expect("valid memory event counters"));
    assert!(processes_exceeded.expect("valid process event counters"));
}

#[test]
fn shell_process_limit_rejects_zero() {
    // Arrange
    let limits = CgroupLimits::new(64, 100);

    // Act
    let result = limits.with_processes(0);

    // Assert
    let error_kind = match result {
        Err(error) => error.kind(),
        Ok(_) => panic!("zero process limit must be rejected"),
    };
    assert_eq!(error_kind, ErrorKind::InvalidInput);
}

#[test]
fn generation_can_kill_and_check_a_cgroup() {
    // Arrange
    let workspace = TestWorkspace::new("generation-kill").expect("test workspace");
    fs::write(workspace.root.join("cgroup.kill"), "0").expect("kill control");
    fs::write(
        workspace.root.join("cgroup.events"),
        "populated 0\nfrozen 0\n",
    )
    .expect("cgroup events");
    let generation = Generation {
        cgroup_path: workspace.root.clone(),
    };

    // Act
    let terminated = generation.terminate_all();
    let empty = generation.is_empty();
    let kill_value =
        fs::read_to_string(workspace.root.join("cgroup.kill")).expect("cgroup kill value");

    // Assert
    assert!(terminated.is_ok());
    assert_eq!(kill_value, "1");
    assert!(empty.expect("valid cgroup events report empty"));
}

#[test]
fn file_descriptor_closes_on_drop_and_only_once() {
    // Arrange
    let (owned, mut peer) = UnixStream::pair().expect("connected Unix stream pair");
    let mut descriptor = FileDescriptor::from_owned(owned);
    let descriptor_fd: RawFd = descriptor.as_raw_fd();
    assert!(descriptor_fd >= 0);

    // Act
    descriptor.close();
    descriptor.close();
    drop(descriptor);
    let write_result = peer.write_all(b"closed");

    // Assert
    assert!(write_result.is_err());
}

#[test]
fn join_cgroup_formats_the_pid_in_a_fixed_buffer() {
    // Arrange
    let process_id = ProcessId::new(123_456);
    let mut buffer = [0u8; 20];

    // Act
    let range = process_id.format_into(&mut buffer);

    // Assert
    assert_eq!(&buffer[range], b"123456");
}

fn filter_instruction(code: u32, jt: u8, jf: u8, k: u32) -> (u16, u8, u8, u32) {
    (code as u16, jt, jf, k)
}

fn filter_base() -> Vec<(u16, u8, u8, u32)> {
    #[cfg_attr(
        not(target_arch = "x86_64"),
        expect(unused_mut, reason = "Only x86_64 adds the x32 instructions.")
    )]
    let mut instructions = vec![
        filter_instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 4),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            0,
            ProcessSecurity::audit_architecture(),
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_KILL_PROCESS,
        ),
        filter_instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 0),
    ];
    #[cfg(target_arch = "x86_64")]
    instructions.extend([
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JSET | libc::BPF_K,
            0,
            1,
            X32_SYSCALL_BIT,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
    ]);
    instructions
}

fn observed_filter(policy: SocketPolicy) -> Vec<(u16, u8, u8, u32)> {
    ProcessSecurity::socket_filter_program(policy)
        .expect("build socket filter")
        .as_slice()
        .iter()
        .map(|instruction| {
            (
                instruction.code,
                instruction.jt,
                instruction.jf,
                instruction.k,
            )
        })
        .collect()
}

#[test]
fn socket_filter_preserves_unrestricted_policy_and_denies_x32_syscalls() {
    let mut expected = filter_base();
    expected.push(filter_instruction(
        libc::BPF_RET | libc::BPF_K,
        0,
        0,
        libc::SECCOMP_RET_ALLOW,
    ));

    assert_eq!(observed_filter(SocketPolicy::Unrestricted), expected);
}

#[test]
fn socket_filter_denies_all_sockets_for_shell_policy() {
    let mut expected = filter_base();
    expected.extend([
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            4,
            0,
            libc::SYS_socket as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            4,
            0,
            libc::SYS_socketpair as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            1,
            libc::SYS_io_uring_setup as u32,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        filter_instruction(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
    ]);

    assert_eq!(SHELL_SOCKET_POLICY, SocketPolicy::DenyAll);
    assert_eq!(observed_filter(SHELL_SOCKET_POLICY), expected);
}

#[test]
fn socket_filter_allows_only_inet_streams_and_unix_sockets_for_sidecars() {
    let mut expected = filter_base();
    expected.extend([
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            4,
            0,
            libc::SYS_socket as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            12,
            0,
            libc::SYS_socketpair as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            1,
            libc::SYS_io_uring_setup as u32,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        filter_instruction(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW),
        filter_instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 16),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            6,
            0,
            libc::AF_UNIX as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            0,
            libc::AF_INET as u32,
        ),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            3,
            libc::AF_INET6 as u32,
        ),
        filter_instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 24),
        filter_instruction(libc::BPF_ALU | libc::BPF_AND | libc::BPF_K, 0, 0, 0xf),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            0,
            libc::SOCK_STREAM as u32,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        filter_instruction(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW),
        filter_instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 16),
        filter_instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            0,
            libc::AF_UNIX as u32,
        ),
        filter_instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        filter_instruction(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW),
    ]);

    assert_eq!(SIDECAR_SOCKET_POLICY, SocketPolicy::StreamOnly);
    assert_eq!(observed_filter(SIDECAR_SOCKET_POLICY), expected);
}

#[test]
fn shell_shebang_requires_an_absolute_interpreter_path() {
    // Arrange
    let workspace = TestWorkspace::new("shell-relative-shebang").expect("test workspace");
    let script = workspace.root.join("script");
    fs::write(&script, b"#!relative/interpreter\n").expect("script fixture");
    let mut file = fs::File::open(&script).expect("script file");

    // Act
    let result = LandlockRuleset::shebang_interpreter(&mut file);

    // Assert
    assert_eq!(
        result.map_err(|error| error.kind()),
        Err(ErrorKind::InvalidData)
    );
}

#[test]
fn shell_elf_interpreter_is_extracted_from_the_allowlisted_binary() {
    // Arrange
    let executable = Path::new("/bin/sh");
    if !executable.exists() {
        return;
    }
    let executable = fs::canonicalize(executable).expect("canonical shell path");

    // Act
    let interpreter = LandlockRuleset::executable_interpreter(&executable)
        .expect("inspect executable interpreter");

    // Assert
    if let Some(interpreter) = interpreter {
        assert!(interpreter.is_absolute());
        assert!(interpreter.exists());
    }
}

#[test]
fn prepare_rolls_back_cgroup_directory_when_landlock_setup_fails() {
    // Arrange
    let workspace = TestWorkspace::new("rollback").expect("temporary test workspace");
    let cgroup_root = workspace.cgroup_root().expect("temporary cgroup root");
    let executable = workspace.root.join("missing-executable");
    let limits = CgroupLimits::new(64, 100);
    let cgroup = CgroupDirectory::create(&cgroup_root, "test.plugin", &limits)
        .expect("temporary cgroup directory");

    // Act
    let result = PreparedEnforcement::prepare_landlock_for_abi(
        cgroup,
        &workspace.working,
        &executable,
        1,
        None,
        0,
        REQUIRED_LANDLOCK_ABI,
    );
    let error_kind = match result {
        Ok(prepared) => {
            drop(prepared);
            None
        }
        Err(error) => Some(error.kind()),
    };
    let created_cgroups = fs::read_dir(&cgroup_root)
        .expect("cgroup root entries")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|file_type| file_type.is_dir()))
        .count();

    // Assert
    assert_eq!(error_kind, Some(ErrorKind::Unsupported));
    assert_eq!(created_cgroups, 0);
}

#[cfg(target_os = "linux")]
mod linux_integration {
    use std::env;
    use std::io;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::{
        SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener, UnixStream,
    };
    use std::path::{Path, PathBuf};
    use std::process::{Command as StdCommand, Stdio as StdStdio};
    use std::time::Duration;

    use uuid::Uuid;

    use super::super::SHELL_REQUIRED_LANDLOCK_ABI;
    #[cfg(target_arch = "x86_64")]
    use super::super::X32_SYSCALL_BIT;
    use super::{
        CgroupDirectory, CgroupLimits, Command, LandlockRuleset, PreparedEnforcement, Stdio,
        TcpListener, TestWorkspace, fs,
    };
    use std::os::linux::net::SocketAddrExt;
    use tokio::time::timeout;

    const PROBE_ENV: &str = "FLEKTOR_SEC02_SANDBOX_PROBE";
    const PROBE_TEST_NAME: &str = "sandbox_linux::tests::linux_integration::sandbox_probe_child";

    fn sidecar_enforcement(
        workspace: &TestWorkspace,
        callback_port: u16,
        endpoint_port: Option<u16>,
    ) -> PreparedEnforcement {
        PreparedEnforcement::prepare(
            "sec02.integration",
            64,
            100,
            &workspace.working,
            &env::current_exe().expect("sandbox probe test executable"),
            callback_port,
            endpoint_port,
        )
        .expect("delegated cgroup and sidecar Landlock setup")
    }

    async fn run_sandbox_probe(
        workspace: &TestWorkspace,
        prepared: &PreparedEnforcement,
        probe: &str,
        values: &[(&str, &str)],
    ) -> std::process::ExitStatus {
        let mut command = Command::new(env::current_exe().expect("test executable"));
        command
            .arg("--exact")
            .arg(PROBE_TEST_NAME)
            .arg("--nocapture")
            .env(PROBE_ENV, probe)
            .current_dir(&workspace.working)
            .stdin(Stdio::null());
        for (key, value) in values {
            command.env(key, value);
        }
        prepared.install_in_child(&mut command);
        let output = command.output().await.expect("run sidecar sandbox probe");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stdout.contains("running 1 test"),
            "the sandbox probe did not run: {stdout}{stderr}"
        );
        if !output.status.success() {
            println!("{stdout}{stderr}");
        }
        output.status
    }

    fn assert_socket_denied(domain: libc::c_int, socket_type: libc::c_int, protocol: libc::c_int) {
        // SAFETY: All three arguments are scalar socket parameters and the returned descriptor
        // is closed immediately if the policy unexpectedly permits this socket.
        let descriptor = unsafe { libc::socket(domain, socket_type, protocol) };
        if descriptor >= 0 {
            // SAFETY: `descriptor` is the newly created socket returned by the call above.
            unsafe { libc::close(descriptor) };
            panic!("socket({domain}, {socket_type}, {protocol}) was unexpectedly allowed");
        }
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
    }

    fn assert_socket_allowed(domain: libc::c_int, socket_type: libc::c_int, protocol: libc::c_int) {
        // SAFETY: All three arguments are scalar socket parameters; the valid descriptor is
        // closed immediately below.
        let descriptor = unsafe { libc::socket(domain, socket_type, protocol) };
        assert!(
            descriptor >= 0,
            "socket({domain}, {socket_type}, {protocol}): {}",
            io::Error::last_os_error()
        );
        // SAFETY: `descriptor` is the newly created socket returned by the call above.
        assert_eq!(unsafe { libc::close(descriptor) }, 0);
    }

    #[test]
    fn sandbox_probe_child() {
        let Ok(probe) = env::var(PROBE_ENV) else {
            return;
        };
        match probe.as_str() {
            "udp" => assert_socket_denied(libc::AF_INET, libc::SOCK_DGRAM, 0),
            "non-stream-families" => {
                assert_socket_denied(libc::AF_INET, libc::SOCK_RAW, libc::IPPROTO_ICMP);
                assert_socket_denied(
                    libc::AF_PACKET,
                    libc::SOCK_RAW,
                    (libc::ETH_P_ALL as u16).to_be() as libc::c_int,
                );
                assert_socket_denied(libc::AF_NETLINK, libc::SOCK_RAW, 0);
            }
            "tcp" => {
                let callback_port = env::var("FLEKTOR_SEC02_CALLBACK_PORT")
                    .expect("callback port")
                    .parse::<u16>()
                    .expect("valid callback port");
                let endpoint_port = env::var("FLEKTOR_SEC02_ENDPOINT_PORT")
                    .expect("endpoint port")
                    .parse::<u16>()
                    .expect("valid endpoint port");
                assert_socket_allowed(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
                assert_socket_allowed(libc::AF_INET6, libc::SOCK_STREAM, 0);
                std::net::TcpStream::connect(("127.0.0.1", callback_port))
                    .expect("connect to the Host callback port");
                std::net::TcpListener::bind(("127.0.0.2", endpoint_port))
                    .expect("bind the sidecar endpoint port");
            }
            "unix" => {
                let stream_path = Path::new("unix-stream.sock");
                let datagram_path = Path::new("unix-datagram.sock");
                let (_stream, _peer) = UnixStream::pair().expect("Unix stream socketpair");
                let listener = UnixListener::bind(stream_path).expect("pathname stream socket");
                let datagram = UnixDatagram::bind(datagram_path).expect("pathname datagram socket");
                drop((listener, datagram));
                fs::remove_file(stream_path).expect("remove stream socket");
                fs::remove_file(datagram_path).expect("remove datagram socket");
            }
            "abstract" => {
                let name = env::var("FLEKTOR_SEC02_ABSTRACT_NAME").expect("abstract socket name");
                let address = UnixSocketAddr::from_abstract_name(name.as_bytes())
                    .expect("abstract socket address");
                let error = UnixStream::connect_addr(&address)
                    .expect_err("outside-domain abstract socket must be inaccessible");
                assert_eq!(error.kind(), io::ErrorKind::PermissionDenied, "{error}");
            }
            "signal" => {
                let pid = env::var("FLEKTOR_SEC02_VICTIM_PID")
                    .expect("victim process id")
                    .parse::<libc::pid_t>()
                    .expect("valid victim process id");
                // SAFETY: `pid` is a live process ID supplied by the parent test; the
                // sandbox must deny this signal before the kernel delivers it.
                let result = unsafe { libc::kill(pid, libc::SIGTERM) };
                assert_eq!(
                    result, -1,
                    "signal to an outside-domain process was allowed"
                );
                assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
            }
            #[cfg(target_arch = "x86_64")]
            "x32" => {
                // SAFETY: The syscall is deliberately issued with the x32 syscall-number
                // bit to verify that the seccomp policy rejects that ABI variant.
                let result = unsafe {
                    libc::syscall(
                        (libc::SYS_socket as libc::c_long) | (X32_SYSCALL_BIT as libc::c_long),
                        libc::AF_INET,
                        libc::SOCK_DGRAM,
                        0,
                    )
                };
                assert_eq!(result, -1, "x32 socket syscall was allowed");
                assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
            }
            "non-loopback-callback" => {
                let address = env::var("FLEKTOR_SEC02_CALLBACK_ADDRESS")
                    .expect("non-loopback callback address")
                    .parse::<std::net::SocketAddrV4>()
                    .expect("valid IPv4 callback address");
                std::net::TcpStream::connect(address)
                    .expect("documented callback-port address residual");
            }
            other => panic!("unknown sandbox probe {other}"),
        }
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_cannot_create_a_udp_socket() {
        let workspace = TestWorkspace::new("sidecar-udp").expect("test workspace");
        let prepared = sidecar_enforcement(&workspace, 1, None);

        let status = run_sandbox_probe(&workspace, &prepared, "udp", &[]).await;

        assert!(
            status.success(),
            "UDP socket denial probe exited with {status}"
        );
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_cannot_create_raw_packet_or_netlink_sockets() {
        let workspace = TestWorkspace::new("sidecar-raw-sockets").expect("test workspace");
        let prepared = sidecar_enforcement(&workspace, 1, None);

        let status = run_sandbox_probe(&workspace, &prepared, "non-stream-families", &[]).await;

        assert!(
            status.success(),
            "raw socket denial probe exited with {status}"
        );
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_can_still_connect_to_the_callback_port_and_listen_on_its_endpoint_port() {
        let workspace = TestWorkspace::new("sidecar-stream-sockets").expect("test workspace");
        let callback = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("Host callback listener");
        let port = callback.local_addr().expect("callback address").port();
        let prepared = sidecar_enforcement(&workspace, port, Some(port));
        let port_string = port.to_string();
        let values = [
            ("FLEKTOR_SEC02_CALLBACK_PORT", port_string.as_str()),
            ("FLEKTOR_SEC02_ENDPOINT_PORT", port_string.as_str()),
        ];

        let status = run_sandbox_probe(&workspace, &prepared, "tcp", &values).await;

        assert!(status.success(), "TCP stream probe exited with {status}");
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_can_create_unix_stream_and_datagram_sockets_in_its_working_directory() {
        let workspace = TestWorkspace::new("sidecar-unix-sockets").expect("test workspace");
        let prepared = sidecar_enforcement(&workspace, 1, None);

        let status = run_sandbox_probe(&workspace, &prepared, "unix", &[]).await;

        assert!(status.success(), "Unix socket probe exited with {status}");
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_cannot_connect_to_an_abstract_unix_socket_outside_its_domain() {
        let workspace = TestWorkspace::new("sidecar-abstract-socket").expect("test workspace");
        let name = format!("flektor-sec02-{}", Uuid::new_v4());
        let address =
            UnixSocketAddr::from_abstract_name(name.as_bytes()).expect("abstract socket address");
        let listener = UnixListener::bind_addr(&address).expect("outside-domain listener");
        let prepared = sidecar_enforcement(&workspace, 1, None);
        let values = [("FLEKTOR_SEC02_ABSTRACT_NAME", name.as_str())];

        let status = run_sandbox_probe(&workspace, &prepared, "abstract", &values).await;

        assert!(
            status.success(),
            "abstract socket probe exited with {status}"
        );
        drop(listener);
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn sidecar_cannot_signal_a_process_outside_its_domain() {
        let workspace = TestWorkspace::new("sidecar-external-signal").expect("test workspace");
        let mut victim = StdCommand::new("/bin/sleep")
            .arg("60")
            .stdin(StdStdio::null())
            .stdout(StdStdio::null())
            .stderr(StdStdio::null())
            .spawn()
            .expect("start signal victim");
        let victim_pid = victim.id().to_string();
        let values = [("FLEKTOR_SEC02_VICTIM_PID", victim_pid.as_str())];
        let prepared = sidecar_enforcement(&workspace, 1, None);

        let status = run_sandbox_probe(&workspace, &prepared, "signal", &values).await;
        let victim_alive = victim.try_wait().expect("check signal victim").is_none();
        let _ = victim.kill();
        let _ = victim.wait();

        assert!(status.success(), "signal scope probe exited with {status}");
        assert!(victim_alive, "the outside-domain victim received a signal");
    }

    #[cfg(target_arch = "x86_64")]
    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn x32_socket_numbers_are_denied_on_x86_64_when_supported_by_the_kernel() {
        // SAFETY: This probes the x32 syscall number in the unsandboxed test process and
        // closes the socket immediately when the running kernel accepts that ABI variant.
        let descriptor = unsafe {
            libc::syscall(
                (libc::SYS_socket as libc::c_long) | (X32_SYSCALL_BIT as libc::c_long),
                libc::AF_INET,
                libc::SOCK_DGRAM,
                0,
            )
        };
        if descriptor < 0 {
            println!(
                "skip: kernel does not accept x32 socket syscalls ({})",
                io::Error::last_os_error()
            );
            return;
        }
        // SAFETY: `descriptor` is the socket returned by the successful probe syscall.
        assert_eq!(unsafe { libc::close(descriptor as libc::c_int) }, 0);

        let workspace = TestWorkspace::new("sidecar-x32-socket").expect("test workspace");
        let prepared = sidecar_enforcement(&workspace, 1, None);
        let status = run_sandbox_probe(&workspace, &prepared, "x32", &[]).await;

        assert!(
            status.success(),
            "x32 socket denial probe exited with {status}"
        );
    }

    fn primary_non_loopback_ipv4() -> io::Result<std::net::Ipv4Addr> {
        let route_probe = std::net::UdpSocket::bind((std::net::Ipv4Addr::UNSPECIFIED, 0))?;
        route_probe.connect((std::net::Ipv4Addr::new(192, 0, 2, 1), 9))?;
        match route_probe.local_addr()?.ip() {
            std::net::IpAddr::V4(address) if !address.is_loopback() => Ok(address),
            _ => Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "no non-loopback IPv4 address is available",
            )),
        }
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10, a delegated Linux cgroups v2 subtree, and IPv4 routing"]
    async fn sidecar_can_connect_to_the_callback_port_on_a_non_loopback_address() {
        let workspace =
            TestWorkspace::new("sidecar-callback-address-limit").expect("test workspace");
        let callback = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("Host callback listener");
        let port = callback.local_addr().expect("callback address").port();
        let address = primary_non_loopback_ipv4().expect("primary non-loopback IPv4 route");
        let residual_listener = TcpListener::bind((address, port))
            .await
            .expect("listener on the same callback port at another local address");
        let prepared = sidecar_enforcement(&workspace, port, None);
        let address_string = format!("{address}:{port}");
        let values = [("FLEKTOR_SEC02_CALLBACK_ADDRESS", address_string.as_str())];

        let status =
            run_sandbox_probe(&workspace, &prepared, "non-loopback-callback", &values).await;
        let accepted = timeout(Duration::from_secs(1), residual_listener.accept()).await;

        assert!(
            status.success(),
            "documented residual probe exited with {status}"
        );
        assert!(
            accepted.is_ok(),
            "the non-loopback callback-port connect was not accepted"
        );
    }

    #[test]
    #[ignore = "requires a Linux cgroups v2 subtree delegated to the test runner"]
    fn delegated_cgroup_writes_resource_limits_without_landlock() {
        // Arrange
        let limits = CgroupLimits::new(64, 100);
        let cgroup = CgroupDirectory::create(
            &CgroupDirectory::configured_root(),
            "resource-limits",
            &limits,
        )
        .expect("delegated resource cgroup");
        let cgroup_path = cgroup.path().to_path_buf();

        // Act
        let memory_max = fs::read_to_string(cgroup_path.join("memory.max")).expect("memory.max");
        let cpu_max = fs::read_to_string(cgroup_path.join("cpu.max")).expect("cpu.max");
        drop(cgroup);

        // Assert
        assert_eq!(memory_max.trim(), "67108864");
        assert_eq!(cpu_max.trim(), "100000 100000");
        assert!(!cgroup_path.exists());
    }

    #[tokio::test]
    #[ignore = "requires a Linux cgroups v2 subtree delegated to the test runner"]
    async fn delegated_cgroup_applies_limits_and_tracks_the_child() {
        // Arrange
        let workspace = TestWorkspace::new("cgroup").expect("temporary test workspace");
        let prepared = PreparedEnforcement::prepare(
            "test.plugin",
            64,
            100,
            &workspace.working,
            Path::new("/bin/bash"),
            1,
            None,
        )
        .expect("delegated cgroup and Landlock setup");
        let memory_max =
            fs::read_to_string(prepared.cgroup.path().join("memory.max")).expect("memory.max");
        let cpu_max = fs::read_to_string(prepared.cgroup.path().join("cpu.max")).expect("cpu.max");
        let mut command = Command::new("/bin/bash");
        command
            .arg("-c")
            .arg("read -r")
            .current_dir(&workspace.working)
            .stdin(Stdio::piped());
        prepared.install_in_child(&mut command);

        // Act
        let mut child = command.spawn().expect("confined child");
        let pid = child.id().expect("child pid").to_string();
        let members =
            fs::read_to_string(prepared.cgroup.path().join("cgroup.procs")).expect("cgroup.procs");
        child.kill().await.expect("kill confined child");
        child.wait().await.expect("wait confined child");

        // Assert
        assert_eq!(memory_max.trim(), "67108864");
        assert_eq!(cpu_max.trim(), "100000 100000");
        assert!(members.split_whitespace().any(|member| member == pid));
        assert!(workspace.outside.is_dir());
        drop(prepared);
    }

    #[tokio::test]
    #[ignore = "requires Landlock ABI 10 and a delegated Linux cgroups v2 subtree"]
    async fn landlock_applies_declared_filesystem_and_network_rules() {
        // Arrange
        let workspace = TestWorkspace::new("landlock").expect("temporary test workspace");
        let allowed_listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("allowed listener");
        let denied_listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("denied listener");
        let allowed_port = allowed_listener
            .local_addr()
            .expect("allowed address")
            .port();
        let denied_port = denied_listener.local_addr().expect("denied address").port();
        let prepared = PreparedEnforcement::prepare(
            "test.plugin",
            64,
            100,
            &workspace.working,
            Path::new("/bin/bash"),
            allowed_port,
            None,
        )
        .expect("delegated cgroup and Landlock setup");
        let command_script = format!(
            "set -eu\nprintf allowed > '{}/allowed'\nif printf denied > '{}/denied'; then exit 11; fi\n: > /dev/tcp/127.0.0.1/{allowed_port}\nif : > /dev/tcp/127.0.0.1/{denied_port}; then exit 12; fi",
            workspace.working.display(),
            workspace.outside.display(),
        );
        let mut command = Command::new("/bin/bash");
        command
            .arg("-c")
            .arg(command_script)
            .current_dir(&workspace.working)
            .stdin(Stdio::null());
        prepared.install_in_child(&mut command);

        // Act
        let status = command
            .status()
            .await
            .expect("confined filesystem and network probe");

        // Assert
        assert!(status.success(), "probe exited with {status}");
        assert_eq!(
            fs::read_to_string(workspace.working.join("allowed")).unwrap(),
            "allowed"
        );
        assert!(!workspace.outside.join("denied").exists());
        drop(prepared);
        drop(allowed_listener);
        drop(denied_listener);
    }

    #[tokio::test]
    async fn shell_landlock_confines_files_and_executable_allowlist() {
        // Arrange
        match LandlockRuleset::abi_version() {
            Ok(abi) if abi >= SHELL_REQUIRED_LANDLOCK_ABI => {}
            _ => return,
        }
        let workspace = TestWorkspace::new("shell-landlock").expect("temporary workspace");
        fs::write(workspace.outside.join("secret"), "outside").expect("outside fixture");
        let workspace_executable = workspace.working.join("created-executable");
        fs::write(&workspace_executable, "#!/bin/sh\nexit 0\n")
            .expect("workspace executable fixture");
        fs::set_permissions(&workspace_executable, fs::Permissions::from_mode(0o755))
            .expect("workspace executable permissions");
        let cgroup_path = workspace.root.join("shell-cgroup");
        fs::create_dir(&cgroup_path).expect("fake cgroup");
        fs::write(cgroup_path.join("cgroup.procs"), "").expect("fake membership file");
        let cgroup = CgroupDirectory {
            path: cgroup_path,
            remove_on_drop: false,
        };
        let shell = PathBuf::from("/bin/bash");
        let prepared = PreparedEnforcement::prepare_shell_landlock(
            cgroup,
            &workspace.working,
            std::slice::from_ref(&shell),
        )
        .expect("Shell Landlock policy");
        let command_script = format!(
            "set -eu\nprintf allowed > '{}/allowed'\nif printf denied > '{}/denied'; then exit 11; fi\nif read value < '{}/secret'; then exit 12; fi\nif /bin/true; then exit 13; fi\nif '{}/created-executable'; then exit 14; fi\nif : > /dev/udp/127.0.0.1/9; then exit 15; fi",
            workspace.working.display(),
            workspace.outside.display(),
            workspace.outside.display(),
            workspace.working.display(),
        );
        let mut command = Command::new(&shell);
        command
            .arg("-c")
            .arg(command_script)
            .current_dir(&workspace.working)
            .stdin(Stdio::null());
        prepared.install_in_child(&mut command);

        // Act
        let status = command.status().await.expect("run confined shell probes");

        // Assert
        assert!(
            status.success(),
            "confined shell probe exited with {status}"
        );
        assert_eq!(
            fs::read_to_string(workspace.working.join("allowed")).expect("workspace output"),
            "allowed"
        );
        assert!(!workspace.outside.join("denied").exists());
        drop(prepared);
    }
}
