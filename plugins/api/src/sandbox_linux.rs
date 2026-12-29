#![cfg(target_os = "linux")]

//! Linux process-enforcement primitives for plugin sidecars.
//!
//! Preparation owns the temporary cgroup and every descriptor until the child has been spawned.
//! Failed setup removes the partial cgroup. The child pre-exec callback uses only a fixed stack
//! buffer and kernel calls, so it does not allocate or acquire locks after `fork`.

#![deny(
    clippy::undocumented_unsafe_blocks,
    clippy::multiple_unsafe_ops_per_block
)]

use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::mem;
use std::ops::Range;
use std::os::fd::{AsRawFd, IntoRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::ptr;

use tokio::process::Command;
use uuid::Uuid;

const CGROUP_ROOT_ENV: &str = "FLEKTOR_PLUGIN_CGROUP_ROOT";
const DEFAULT_CGROUP_ROOT: &str = "/sys/fs/cgroup/flektor";
const CPU_PERIOD_US: u64 = 100_000;
const REQUIRED_LANDLOCK_ABI: i32 = 10;
const SHELL_REQUIRED_LANDLOCK_ABI: i32 = 5;

const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;
const LANDLOCK_RULE_NET_PORT: u32 = 2;
const LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET: u64 = 1 << 0;
const LANDLOCK_SCOPE_SIGNAL: u64 = 1 << 1;

const FS_EXECUTE: u64 = 1 << 0;
const FS_WRITE_FILE: u64 = 1 << 1;
const FS_READ_FILE: u64 = 1 << 2;
const FS_READ_DIR: u64 = 1 << 3;
const FS_REMOVE_DIR: u64 = 1 << 4;
const FS_REMOVE_FILE: u64 = 1 << 5;
const FS_MAKE_CHAR: u64 = 1 << 6;
const FS_MAKE_DIR: u64 = 1 << 7;
const FS_MAKE_REG: u64 = 1 << 8;
const FS_MAKE_SOCK: u64 = 1 << 9;
const FS_MAKE_FIFO: u64 = 1 << 10;
const FS_MAKE_BLOCK: u64 = 1 << 11;
const FS_MAKE_SYM: u64 = 1 << 12;
const FS_REFER: u64 = 1 << 13;
const FS_TRUNCATE: u64 = 1 << 14;
const FS_IOCTL_DEV: u64 = 1 << 15;

const NET_BIND_TCP: u64 = 1 << 0;
const NET_CONNECT_TCP: u64 = 1 << 1;
const SIDECAR_SCOPED_ACCESS: u64 = LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL;
const MAX_SOCKET_FILTER_INSTRUCTIONS: usize = 32;
#[cfg(target_arch = "x86_64")]
const X32_SYSCALL_BIT: u32 = 0x4000_0000;

const WORKING_DIRECTORY_ACCESS: u64 = FS_EXECUTE
    | FS_WRITE_FILE
    | FS_READ_FILE
    | FS_READ_DIR
    | FS_REMOVE_DIR
    | FS_REMOVE_FILE
    | FS_MAKE_DIR
    | FS_MAKE_REG
    | FS_MAKE_SOCK
    | FS_MAKE_FIFO
    | FS_MAKE_SYM
    | FS_REFER
    | FS_TRUNCATE;
const SHELL_WORKING_DIRECTORY_ACCESS: u64 = WORKING_DIRECTORY_ACCESS & !FS_EXECUTE;
const RUNTIME_DIRECTORY_ACCESS: u64 = FS_EXECUTE | FS_READ_FILE | FS_READ_DIR;
const SHELL_RUNTIME_DIRECTORY_ACCESS: u64 = FS_READ_FILE | FS_READ_DIR;
const HANDLED_FS_ACCESS: u64 =
    WORKING_DIRECTORY_ACCESS | FS_MAKE_CHAR | FS_MAKE_BLOCK | FS_IOCTL_DEV;
const HANDLED_NET_ACCESS: u64 = NET_BIND_TCP | NET_CONNECT_TCP;
const RUNTIME_PATHS: [&str; 9] = [
    "/lib",
    "/lib64",
    "/usr/lib",
    "/usr/lib64",
    "/usr/local/lib",
    "/usr/local/lib64",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d",
];

const MAX_EXECUTABLE_INTERPRETER_DEPTH: usize = 4;
const MAX_ELF_PROGRAM_HEADERS: u16 = 1_024;
const MAX_ELF_PROGRAM_HEADER_BYTES: u16 = 128;
const MAX_SHEBANG_BYTES: usize = 4_096;
const MAX_ELF_INTERPRETER_BYTES: u64 = 4_096;

/// Makes Linux sidecars terminate when their supervising process exits unexpectedly.
pub struct ParentDeathGuard;

impl ParentDeathGuard {
    /// Registers parent-death signaling for the next Linux child launch.
    pub fn arm(command: &mut Command) {
        // SAFETY: `getpid` takes no pointers and has no preconditions beyond running on Linux.
        let expected_parent = unsafe { libc::getpid() };
        let callback = move || {
            // SAFETY: `prctl` receives only fixed scalar arguments and runs on Linux.
            if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) } != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `getppid` has no preconditions beyond running on Linux.
            if unsafe { libc::getppid() } != expected_parent {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "plugin supervisor exited during sidecar startup",
                ));
            }
            Ok(())
        };
        // SAFETY: the callback uses only fixed stack data and kernel calls after fork; the
        // command remains exclusively borrowed while this callback is registered.
        unsafe {
            command.as_std_mut().pre_exec(callback);
        }
    }
}

#[repr(C)]
struct LandlockRulesetAttr {
    handled_access_fs: u64,
    handled_access_net: u64,
    scoped: u64,
}

#[repr(C)]
struct LandlockPathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

#[repr(C)]
struct LandlockNetPortAttr {
    allowed_access: u64,
    port: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SocketPolicy {
    Unrestricted,
    DenyAll,
    StreamOnly,
}

const SHELL_SOCKET_POLICY: SocketPolicy = SocketPolicy::DenyAll;
const SIDECAR_SOCKET_POLICY: SocketPolicy = SocketPolicy::StreamOnly;

struct SocketFilterProgram {
    instructions: [libc::sock_filter; MAX_SOCKET_FILTER_INSTRUCTIONS],
    length: u16,
}

impl SocketFilterProgram {
    #[cfg(test)]
    fn as_slice(&self) -> &[libc::sock_filter] {
        &self.instructions[..usize::from(self.length)]
    }
}

struct CgroupLimits {
    max_memory_mb: u64,
    max_cpu_percent: u32,
    max_processes: Option<u32>,
}

impl CgroupLimits {
    fn new(max_memory_mb: u64, max_cpu_percent: u32) -> Self {
        Self {
            max_memory_mb,
            max_cpu_percent,
            max_processes: None,
        }
    }

    fn with_processes(mut self, max_processes: u32) -> io::Result<Self> {
        if max_processes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "plugin process limit must be greater than zero",
            ));
        }
        self.max_processes = Some(max_processes);
        Ok(self)
    }

    fn memory_bytes(&self) -> io::Result<u64> {
        if self.max_memory_mb == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "plugin memory limit must be greater than zero",
            ));
        }
        self.max_memory_mb.checked_mul(1024 * 1024).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "plugin memory limit overflows cgroup memory.max",
            )
        })
    }

    fn cpu_quota_us(&self) -> io::Result<u64> {
        if self.max_cpu_percent == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "plugin CPU limit must be greater than zero",
            ));
        }
        u64::from(self.max_cpu_percent)
            .checked_mul(CPU_PERIOD_US)
            .and_then(|value| value.checked_div(100))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "plugin CPU limit overflows cgroup cpu.max",
                )
            })
    }
}

struct CgroupDirectory {
    path: PathBuf,
    remove_on_drop: bool,
}

impl CgroupDirectory {
    fn configured_root() -> PathBuf {
        env::var_os(CGROUP_ROOT_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_CGROUP_ROOT))
    }

    fn create(root: &Path, plugin_id: &str, limits: &CgroupLimits) -> io::Result<Self> {
        let memory_bytes = limits.memory_bytes()?;
        Self::validate_root(root, limits.max_processes.is_some())?;
        let path = root.join(format!("{plugin_id}-{}", Uuid::new_v4()));
        fs::create_dir(&path)?;
        let directory = Self {
            path,
            remove_on_drop: true,
        };
        Self::write_value(
            &directory.path.join("memory.max"),
            &memory_bytes.to_string(),
        )?;
        let quota = limits.cpu_quota_us()?;
        Self::write_value(
            &directory.path.join("cpu.max"),
            &format!("{quota} {CPU_PERIOD_US}"),
        )?;
        if let Some(max_processes) = limits.max_processes {
            Self::write_value(&directory.path.join("pids.max"), &max_processes.to_string())?;
        }
        Ok(directory)
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn validate_root(root: &Path, require_process_controller: bool) -> io::Result<()> {
        if !root.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("cgroup root does not exist: {}", root.display()),
            ));
        }
        let controllers = fs::read_to_string(root.join("cgroup.controllers"))?;
        if !Self::has_controller(&controllers, "cpu")
            || !Self::has_controller(&controllers, "memory")
            || (require_process_controller && !Self::has_controller(&controllers, "pids"))
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "required cgroup v2 controllers are unavailable",
            ));
        }
        let subtree_control_path = root.join("cgroup.subtree_control");
        let subtree_control = fs::read_to_string(&subtree_control_path)?;
        if !Self::has_controller(&subtree_control, "cpu")
            || !Self::has_controller(&subtree_control, "memory")
            || (require_process_controller && !Self::has_controller(&subtree_control, "pids"))
        {
            let value = if require_process_controller {
                "+cpu +memory +pids"
            } else {
                "+cpu +memory"
            };
            Self::write_value(&subtree_control_path, value)?;
            let subtree_control = fs::read_to_string(&subtree_control_path)?;
            if !Self::has_controller(&subtree_control, "cpu")
                || !Self::has_controller(&subtree_control, "memory")
                || (require_process_controller && !Self::has_controller(&subtree_control, "pids"))
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "cgroup v2 cpu and memory controllers could not be enabled",
                ));
            }
        }
        Ok(())
    }

    fn has_controller(value: &str, controller: &str) -> bool {
        value
            .split_whitespace()
            .any(|item| item == controller || item.strip_prefix('+') == Some(controller))
    }

    fn write_value(path: &Path, value: &str) -> io::Result<()> {
        fs::write(path, value.as_bytes())
    }

    fn into_generation_path(mut self) -> PathBuf {
        self.remove_on_drop = false;
        mem::take(&mut self.path)
    }

    fn remove(path: &Path) {
        if fs::remove_dir(path).is_ok() {
            return;
        }
        for control_file in ["cpu.max", "memory.max", "pids.max"] {
            let _ = fs::remove_file(path.join(control_file));
        }
        let _ = fs::remove_dir(path);
    }
}

impl Drop for CgroupDirectory {
    fn drop(&mut self) {
        if self.remove_on_drop {
            Self::remove(&self.path);
        }
    }
}

struct FileDescriptor {
    raw: RawFd,
}

impl FileDescriptor {
    fn from_owned<T: IntoRawFd>(owned: T) -> Self {
        Self {
            raw: owned.into_raw_fd(),
        }
    }

    fn from_raw(raw: RawFd) -> io::Result<Self> {
        if raw < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self { raw })
        }
    }

    fn as_raw_fd(&self) -> RawFd {
        self.raw
    }

    /// Closes the uniquely owned descriptor after invalidating this wrapper's slot.
    ///
    /// The descriptor comes from an owned `IntoRawFd` value or a successful kernel syscall, and
    /// no other owner can close it through this private wrapper.
    fn close(&mut self) {
        let raw = mem::replace(&mut self.raw, -1);
        if raw >= 0 {
            // SAFETY: this wrapper uniquely owns `raw`; replacing its field first prevents a
            // second close if Drop runs again.
            unsafe {
                libc::close(raw);
            }
        }
    }
}

impl Drop for FileDescriptor {
    fn drop(&mut self) {
        self.close();
    }
}

struct CgroupMembership {
    descriptor: FileDescriptor,
}

impl CgroupMembership {
    fn open(cgroup_path: &Path) -> io::Result<Self> {
        let descriptor = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(cgroup_path.join("cgroup.procs"))
            .map(FileDescriptor::from_owned)?;
        Ok(Self { descriptor })
    }

    fn as_raw_fd(&self) -> RawFd {
        self.descriptor.as_raw_fd()
    }

    /// Writes the current child PID through the descriptor borrowed from its live owner.
    ///
    /// The stack buffer is fully initialized before `write`, its pointer remains valid for the
    /// syscall, and the captured descriptor stays owned until `Command::spawn` returns. This path
    /// uses only `getpid` and `write`, which are async-signal-safe after `fork`.
    fn write_current_process_id(fd: RawFd) -> io::Result<()> {
        let mut buffer = [0u8; 20];
        let range = ProcessId::current().format_into(&mut buffer);
        let bytes = &buffer[range];
        // SAFETY: `bytes` is an initialized stack slice that remains live for the syscall, and the
        // caller keeps the borrowed cgroup descriptor open while the callback can run.
        let written = unsafe { libc::write(fd, bytes.as_ptr().cast(), bytes.len()) };
        if written == bytes.len() as isize {
            Ok(())
        } else if written < 0 {
            Err(io::Error::last_os_error())
        } else {
            Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short write while joining cgroup",
            ))
        }
    }
}

struct ProcessId(u32);

impl ProcessId {
    /// Reads the PID from the kernel without allocating or consulting shared process state.
    fn current() -> Self {
        // SAFETY: `getpid` takes no pointers and has no preconditions beyond running on Linux.
        Self(unsafe { libc::getpid() as u32 })
    }

    #[cfg(test)]
    fn new(value: u32) -> Self {
        Self(value)
    }

    fn format_into(&self, buffer: &mut [u8; 20]) -> Range<usize> {
        let mut value = self.0;
        let mut cursor = buffer.len();
        loop {
            cursor -= 1;
            buffer[cursor] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                break;
            }
        }
        cursor..buffer.len()
    }
}

struct LandlockRuleset {
    descriptor: FileDescriptor,
}

impl LandlockRuleset {
    /// Reads the kernel's Landlock ABI version using the null-pointer, zero-size query form.
    fn abi_version() -> io::Result<i32> {
        // SAFETY: the Landlock version query explicitly accepts a null attribute pointer and zero
        // size; no memory is read or written by this query form.
        let version = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                ptr::null::<LandlockRulesetAttr>(),
                0,
                LANDLOCK_CREATE_RULESET_VERSION,
            ) as libc::c_int
        };
        if version < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(version)
        }
    }

    /// Creates a ruleset from a live `repr(C)` attribute value owned by this stack frame.
    fn create(scoped: u64) -> io::Result<Self> {
        let abi = Self::abi_version()?;
        let attributes = LandlockRulesetAttr {
            handled_access_fs: HANDLED_FS_ACCESS,
            handled_access_net: HANDLED_NET_ACCESS,
            scoped,
        };
        let attribute_size = if abi >= 6 {
            mem::size_of::<LandlockRulesetAttr>()
        } else {
            mem::size_of::<LandlockRulesetAttr>() - mem::size_of::<u64>()
        };
        // SAFETY: `attributes` has the matching repr(C) layout, is initialized/aligned, and remains
        // live for the duration of the syscall; the kernel copies it synchronously.
        let raw = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                &attributes as *const LandlockRulesetAttr,
                attribute_size,
                0,
            ) as RawFd
        };
        let descriptor = FileDescriptor::from_raw(raw)?;
        Ok(Self { descriptor })
    }

    fn as_raw_fd(&self) -> RawFd {
        self.descriptor.as_raw_fd()
    }

    fn add_path_rule(&self, path: &Path, allowed_access: u64) -> io::Result<()> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_CLOEXEC)
            .open(path)?;
        let rule = LandlockPathBeneathAttr {
            allowed_access,
            parent_fd: file.as_raw_fd(),
        };
        self.add_rule(LANDLOCK_RULE_PATH_BENEATH, &rule)
    }

    /// Allows one executable file and each interpreter it directly requires.
    ///
    /// Rules are added to exact files, so allowing a command does not grant execute access to
    /// every file in its parent directory. ELF dynamic loaders and script interpreters are
    /// discovered from bounded headers and recursively allowlisted.
    fn add_shell_executable(&self, executable: &Path) -> io::Result<()> {
        let mut current = fs::canonicalize(executable)?;
        for depth in 0..=MAX_EXECUTABLE_INTERPRETER_DEPTH {
            let metadata = fs::metadata(&current)?;
            if !metadata.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("Shell executable is not a file: {}", current.display()),
                ));
            }

            let interpreter = Self::executable_interpreter(&current)?;
            self.add_path_rule(&current, FS_EXECUTE | FS_READ_FILE)?;
            let Some(interpreter) = interpreter else {
                return Ok(());
            };
            if depth == MAX_EXECUTABLE_INTERPRETER_DEPTH {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Shell executable interpreter chain exceeds the configured limit",
                ));
            }
            current = fs::canonicalize(interpreter)?;
        }

        unreachable!("the bounded interpreter loop returns or reports an error")
    }

    fn executable_interpreter(executable: &Path) -> io::Result<Option<PathBuf>> {
        let mut file = fs::File::open(executable)?;
        let mut prefix = [0u8; 4];
        let bytes_read = file.read(&mut prefix)?;
        file.seek(SeekFrom::Start(0))?;

        if bytes_read >= 2 && prefix[..2] == *b"#!" {
            return Self::shebang_interpreter(&mut file).map(Some);
        }
        if bytes_read == prefix.len() && prefix == *b"\x7fELF" {
            return Self::elf_interpreter(&mut file);
        }
        Ok(None)
    }

    fn shebang_interpreter(file: &mut fs::File) -> io::Result<PathBuf> {
        let mut header = Vec::with_capacity(MAX_SHEBANG_BYTES);
        file.take(MAX_SHEBANG_BYTES as u64)
            .read_to_end(&mut header)?;
        let line_end = header
            .iter()
            .position(|byte| *byte == b'\n')
            .unwrap_or(header.len());
        let line = &header[2..line_end];
        let line = line
            .iter()
            .copied()
            .skip_while(u8::is_ascii_whitespace)
            .collect::<Vec<_>>();
        let path_end = line
            .iter()
            .position(u8::is_ascii_whitespace)
            .unwrap_or(line.len());
        if path_end == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Shell script has an empty shebang interpreter",
            ));
        }
        let interpreter = PathBuf::from(std::ffi::OsStr::from_bytes(&line[..path_end]));
        if !interpreter.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Shell script shebang interpreter must be an absolute path",
            ));
        }
        Ok(interpreter)
    }

    fn elf_interpreter(file: &mut fs::File) -> io::Result<Option<PathBuf>> {
        let mut header = [0u8; 64];
        file.read_exact(&mut header)?;
        let is_64_bit = match header[4] {
            1 => false,
            2 => true,
            _ => return Err(Self::invalid_elf("unsupported ELF class")),
        };
        let little_endian = match header[5] {
            1 => true,
            2 => false,
            _ => return Err(Self::invalid_elf("unsupported ELF byte order")),
        };
        let minimum_header_size = if is_64_bit { 64 } else { 52 };
        if header[0..4] != *b"\x7fELF" || header.len() < minimum_header_size {
            return Err(Self::invalid_elf("truncated ELF header"));
        }

        let program_header_offset = if is_64_bit {
            Self::elf_u64(&header[32..40], little_endian)?
        } else {
            u64::from(Self::elf_u32(&header[28..32], little_endian)?)
        };
        let program_header_size = Self::elf_u16(&header[54..56], little_endian)?;
        let program_header_count = Self::elf_u16(&header[56..58], little_endian)?;
        let minimum_program_header_size = if is_64_bit { 56 } else { 32 };
        if program_header_size < minimum_program_header_size
            || program_header_size > MAX_ELF_PROGRAM_HEADER_BYTES
            || program_header_count > MAX_ELF_PROGRAM_HEADERS
        {
            return Err(Self::invalid_elf("invalid ELF program header table"));
        }

        for index in 0..program_header_count {
            let entry_offset = program_header_offset
                .checked_add(u64::from(index) * u64::from(program_header_size))
                .ok_or_else(|| Self::invalid_elf("ELF program header offset overflows"))?;
            file.seek(SeekFrom::Start(entry_offset))?;
            let mut program_header = vec![0u8; usize::from(program_header_size)];
            file.read_exact(&mut program_header)?;
            if Self::elf_u32(&program_header[0..4], little_endian)? != 3 {
                continue;
            }

            let (interpreter_offset, interpreter_size) = if is_64_bit {
                (
                    Self::elf_u64(&program_header[8..16], little_endian)?,
                    Self::elf_u64(&program_header[32..40], little_endian)?,
                )
            } else {
                (
                    u64::from(Self::elf_u32(&program_header[4..8], little_endian)?),
                    u64::from(Self::elf_u32(&program_header[16..20], little_endian)?),
                )
            };
            if interpreter_size == 0 || interpreter_size > MAX_ELF_INTERPRETER_BYTES {
                return Err(Self::invalid_elf("invalid ELF interpreter size"));
            }
            file.seek(SeekFrom::Start(interpreter_offset))?;
            let mut interpreter = vec![0u8; interpreter_size as usize];
            file.read_exact(&mut interpreter)?;
            if interpreter.pop() != Some(0) || interpreter.contains(&0) {
                return Err(Self::invalid_elf("ELF interpreter is not NUL terminated"));
            }
            let interpreter = PathBuf::from(std::ffi::OsStr::from_bytes(&interpreter));
            if !interpreter.is_absolute() {
                return Err(Self::invalid_elf("ELF interpreter is not an absolute path"));
            }
            return Ok(Some(interpreter));
        }
        Ok(None)
    }

    fn elf_u16(bytes: &[u8], little_endian: bool) -> io::Result<u16> {
        let bytes: [u8; 2] = bytes
            .try_into()
            .map_err(|_| Self::invalid_elf("truncated ELF integer"))?;
        Ok(if little_endian {
            u16::from_le_bytes(bytes)
        } else {
            u16::from_be_bytes(bytes)
        })
    }

    fn elf_u32(bytes: &[u8], little_endian: bool) -> io::Result<u32> {
        let bytes: [u8; 4] = bytes
            .try_into()
            .map_err(|_| Self::invalid_elf("truncated ELF integer"))?;
        Ok(if little_endian {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        })
    }

    fn elf_u64(bytes: &[u8], little_endian: bool) -> io::Result<u64> {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| Self::invalid_elf("truncated ELF integer"))?;
        Ok(if little_endian {
            u64::from_le_bytes(bytes)
        } else {
            u64::from_be_bytes(bytes)
        })
    }

    fn invalid_elf(message: &str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, message)
    }

    fn add_network_rule(&self, allowed_access: u64, port: u16) -> io::Result<()> {
        let rule = LandlockNetPortAttr {
            allowed_access,
            port: u64::from(port),
        };
        self.add_rule(LANDLOCK_RULE_NET_PORT, &rule)
    }

    /// Passes a live ruleset attribute to the kernel while its Rust owner remains in scope.
    ///
    /// The private callers pair each rule type with its matching `repr(C)` attribute, and the
    /// reference remains valid and properly aligned for the duration of the syscall.
    fn add_rule<T>(&self, rule_type: u32, rule: &T) -> io::Result<()> {
        // SAFETY: private callers pair each rule type with its repr(C) attribute; `rule` remains
        // live and aligned throughout the synchronous syscall.
        let result = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                self.as_raw_fd(),
                rule_type,
                rule as *const T,
                0,
            )
        };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// Restricts the child using the descriptor captured from its live `PreparedEnforcement`.
    ///
    /// The caller keeps the descriptor owner alive while the pre-exec callback can run, so the
    /// raw descriptor still refers to the ruleset for the entire syscall.
    fn restrict_child(fd: RawFd) -> io::Result<()> {
        // SAFETY: callers pass a live Landlock ruleset descriptor held by `PreparedEnforcement`
        // until the child callback completes.
        let result = unsafe { libc::syscall(libc::SYS_landlock_restrict_self, fd, 0) };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

#[cfg(feature = "security-test-support")]
#[doc(hidden)]
pub fn kernel_probe_landlock_abi_version() -> io::Result<i32> {
    LandlockRuleset::abi_version()
}

struct ProcessSecurity;

impl ProcessSecurity {
    /// Prevents the child from gaining privileges after the pre-exec callback applies policy.
    fn set_no_new_privs() -> io::Result<()> {
        // SAFETY: `prctl` receives only scalar constants and no pointers for this operation.
        let result = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn deny_sockets() -> io::Result<()> {
        Self::install_socket_policy(SocketPolicy::DenyAll)
    }

    fn deny_non_stream_sockets() -> io::Result<()> {
        Self::install_socket_policy(SocketPolicy::StreamOnly)
    }

    fn install_socket_policy(policy: SocketPolicy) -> io::Result<()> {
        if policy == SocketPolicy::Unrestricted {
            return Ok(());
        }
        let mut filter_program = Self::socket_filter_program(policy)?;
        let mut program = libc::sock_fprog {
            len: filter_program.length,
            filter: filter_program.instructions.as_mut_ptr(),
        };
        // SAFETY: `program.filter` points to the initialized, aligned stack buffer owned by
        // `filter_program`; both remain live for the duration of `prctl`, which copies the BPF
        // instructions into the calling process's seccomp filter.
        let result = unsafe {
            libc::prctl(
                libc::PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER,
                &mut program as *mut libc::sock_fprog as libc::c_ulong,
            )
        };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn socket_filter_program(policy: SocketPolicy) -> io::Result<SocketFilterProgram> {
        let architecture = Self::audit_architecture();
        if architecture == 0 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "socket confinement is unsupported on this Linux architecture",
            ));
        }

        let mut instructions = [Self::filter(0, 0, 0, 0); MAX_SOCKET_FILTER_INSTRUCTIONS];
        let mut length = 0;
        macro_rules! push_filter {
            ($code:expr, $jt:expr, $jf:expr, $k:expr) => {{
                let index = length;
                instructions[index] = Self::filter($code, $jt, $jf, $k);
                length += 1;
                index
            }};
        }

        push_filter!(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 4);
        push_filter!(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            0,
            architecture
        );
        push_filter!(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_KILL_PROCESS
        );
        push_filter!(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 0);
        #[cfg(target_arch = "x86_64")]
        {
            push_filter!(
                libc::BPF_JMP | libc::BPF_JSET | libc::BPF_K,
                0,
                1,
                X32_SYSCALL_BIT
            );
            push_filter!(
                libc::BPF_RET | libc::BPF_K,
                0,
                0,
                libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
            );
        }

        if policy == SocketPolicy::Unrestricted {
            push_filter!(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW);
            return Ok(SocketFilterProgram {
                instructions,
                length: u16::try_from(length).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "seccomp filter is too large")
                })?,
            });
        }

        let socket_dispatch = push_filter!(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            0,
            libc::SYS_socket as u32
        );
        let socketpair_dispatch = push_filter!(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            0,
            libc::SYS_socketpair as u32
        );
        push_filter!(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            0,
            1,
            libc::SYS_io_uring_setup as u32
        );
        push_filter!(
            libc::BPF_RET | libc::BPF_K,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
        );
        push_filter!(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW);

        match policy {
            SocketPolicy::Unrestricted => unreachable!("unrestricted policy returned above"),
            SocketPolicy::DenyAll => {
                let socket_denied = length;
                push_filter!(
                    libc::BPF_RET | libc::BPF_K,
                    0,
                    0,
                    libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
                );
                let socketpair_denied = length;
                push_filter!(
                    libc::BPF_RET | libc::BPF_K,
                    0,
                    0,
                    libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
                );
                Self::set_filter_jump(&mut instructions, socket_dispatch, true, socket_denied)?;
                Self::set_filter_jump(
                    &mut instructions,
                    socketpair_dispatch,
                    true,
                    socketpair_denied,
                )?;
            }
            SocketPolicy::StreamOnly => {
                let socket_block = length;
                push_filter!(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 16);
                let unix_domain = push_filter!(
                    libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                    0,
                    0,
                    libc::AF_UNIX as u32
                );
                push_filter!(
                    libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                    1,
                    0,
                    libc::AF_INET as u32
                );
                let ipv6_domain = push_filter!(
                    libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                    0,
                    0,
                    libc::AF_INET6 as u32
                );
                push_filter!(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 24);
                push_filter!(libc::BPF_ALU | libc::BPF_AND | libc::BPF_K, 0, 0, 0xf);
                let stream_type = push_filter!(
                    libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                    1,
                    0,
                    libc::SOCK_STREAM as u32
                );
                let socket_denied = length;
                push_filter!(
                    libc::BPF_RET | libc::BPF_K,
                    0,
                    0,
                    libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
                );
                let socket_allowed = length;
                push_filter!(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW);

                let socketpair_block = length;
                push_filter!(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 16);
                push_filter!(
                    libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                    1,
                    0,
                    libc::AF_UNIX as u32
                );
                push_filter!(
                    libc::BPF_RET | libc::BPF_K,
                    0,
                    0,
                    libc::SECCOMP_RET_ERRNO | libc::EPERM as u32
                );
                push_filter!(libc::BPF_RET | libc::BPF_K, 0, 0, libc::SECCOMP_RET_ALLOW);

                Self::set_filter_jump(&mut instructions, socket_dispatch, true, socket_block)?;
                Self::set_filter_jump(
                    &mut instructions,
                    socketpair_dispatch,
                    true,
                    socketpair_block,
                )?;
                Self::set_filter_jump(&mut instructions, unix_domain, true, socket_allowed)?;
                Self::set_filter_jump(&mut instructions, ipv6_domain, false, socket_denied)?;
                Self::set_filter_jump(&mut instructions, stream_type, true, socket_allowed)?;
            }
        }

        Ok(SocketFilterProgram {
            instructions,
            length: u16::try_from(length).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "seccomp filter is too large")
            })?,
        })
    }

    fn set_filter_jump(
        instructions: &mut [libc::sock_filter; MAX_SOCKET_FILTER_INSTRUCTIONS],
        instruction_index: usize,
        when_true: bool,
        target_index: usize,
    ) -> io::Result<()> {
        let offset = target_index
            .checked_sub(instruction_index + 1)
            .and_then(|offset| u8::try_from(offset).ok())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "seccomp jump is out of range")
            })?;
        let instruction = instructions.get_mut(instruction_index).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "seccomp jump is out of range")
        })?;
        if when_true {
            instruction.jt = offset;
        } else {
            instruction.jf = offset;
        }
        Ok(())
    }

    const fn filter(code: u32, jt: u8, jf: u8, k: u32) -> libc::sock_filter {
        libc::sock_filter {
            code: code as u16,
            jt,
            jf,
            k,
        }
    }

    const fn audit_architecture() -> u32 {
        #[cfg(target_arch = "aarch64")]
        {
            0xc000_00b7
        }
        #[cfg(target_arch = "x86_64")]
        {
            0xc000_003e
        }
        #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
        {
            0
        }
    }
}

/// Prepared cgroup and optional Landlock policy for one child process group.
pub struct PreparedEnforcement {
    cgroup: CgroupDirectory,
    cgroup_membership: CgroupMembership,
    ruleset: Option<LandlockRuleset>,
    socket_policy: SocketPolicy,
}

/// Committed cgroup ownership for a running sidecar generation.
pub struct Generation {
    cgroup_path: PathBuf,
}

impl PreparedEnforcement {
    /// Creates cgroup limits and Landlock rules for one plugin child.
    ///
    /// # Errors
    /// Returns the first unavailable cgroup, syscall, or filesystem error. Any created cgroup is
    /// removed when preparation fails.
    pub fn prepare(
        plugin_id: &str,
        max_memory_mb: u64,
        max_cpu_percent: u32,
        working_directory: &Path,
        executable: &Path,
        host_callback_port: u16,
        plugin_endpoint_port: Option<u16>,
    ) -> io::Result<Self> {
        Self::prepare_at(
            &CgroupDirectory::configured_root(),
            plugin_id,
            max_memory_mb,
            max_cpu_percent,
            working_directory,
            executable,
            None,
            Some(host_callback_port),
            plugin_endpoint_port,
        )
    }

    /// Creates cgroup and Landlock limits for a sidecar launched through a user/network namespace.
    ///
    /// The launcher and sidecar executable are both allowlisted. No TCP port is opened in Landlock;
    /// the fresh network namespace has no interfaces, and the Host communicates through Unix sockets.
    pub fn prepare_with_network_namespace(
        plugin_id: &str,
        max_memory_mb: u64,
        max_cpu_percent: u32,
        working_directory: &Path,
        executable: &Path,
        launcher: &Path,
    ) -> io::Result<Self> {
        Self::prepare_at(
            &CgroupDirectory::configured_root(),
            plugin_id,
            max_memory_mb,
            max_cpu_percent,
            working_directory,
            executable,
            Some(launcher),
            None,
            None,
        )
    }

    /// Creates cgroup and Landlock limits for a local process group.
    ///
    /// The child can read and write only its invocation workspace, read the configured Linux
    /// runtime paths, execute only the supplied allowlisted executables and their interpreters,
    /// and cannot access network sockets. The Host must include any launcher it uses, such as
    /// `unshare`, in `executables`.
    ///
    /// # Errors
    /// Returns an error if delegated cgroup controllers, Landlock, the workspace, or an
    /// allowlisted executable is unavailable. Any cgroup created before a failure is removed.
    pub fn prepare_shell(
        process_id: &str,
        max_memory_mb: u64,
        max_processes: u32,
        working_directory: &Path,
        executables: &[PathBuf],
    ) -> io::Result<Self> {
        let limits = CgroupLimits::new(max_memory_mb, 100).with_processes(max_processes)?;
        let cgroup =
            CgroupDirectory::create(&CgroupDirectory::configured_root(), process_id, &limits)?;
        Self::prepare_shell_landlock(cgroup, working_directory, executables)
    }

    fn prepare_shell_landlock(
        cgroup: CgroupDirectory,
        working_directory: &Path,
        executables: &[PathBuf],
    ) -> io::Result<Self> {
        if executables.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Shell Landlock requires at least one allowlisted executable",
            ));
        }
        let abi = LandlockRuleset::abi_version()?;
        if abi < SHELL_REQUIRED_LANDLOCK_ABI {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "Landlock ABI {SHELL_REQUIRED_LANDLOCK_ABI} is required for Shell, found {abi}"
                ),
            ));
        }
        let working_directory = fs::canonicalize(working_directory)?;
        if !working_directory.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Shell Landlock working directory is not a directory",
            ));
        }

        let ruleset = LandlockRuleset::create(0)?;
        ruleset.add_path_rule(&working_directory, SHELL_WORKING_DIRECTORY_ACCESS)?;
        for runtime_path in RUNTIME_PATHS {
            let runtime_path = Path::new(runtime_path);
            if runtime_path.exists() {
                let access = if runtime_path.is_dir() {
                    SHELL_RUNTIME_DIRECTORY_ACCESS
                } else {
                    FS_READ_FILE
                };
                ruleset.add_path_rule(runtime_path, access)?;
            }
        }
        for executable in executables {
            ruleset.add_shell_executable(executable)?;
        }
        let cgroup_membership = CgroupMembership::open(cgroup.path())?;
        Ok(Self {
            cgroup,
            cgroup_membership,
            ruleset: Some(ruleset),
            socket_policy: SHELL_SOCKET_POLICY,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_at(
        cgroup_root: &Path,
        plugin_id: &str,
        max_memory_mb: u64,
        max_cpu_percent: u32,
        working_directory: &Path,
        executable: &Path,
        launcher: Option<&Path>,
        host_callback_port: Option<u16>,
        plugin_endpoint_port: Option<u16>,
    ) -> io::Result<Self> {
        let limits = CgroupLimits::new(max_memory_mb, max_cpu_percent);
        let cgroup = CgroupDirectory::create(cgroup_root, plugin_id, &limits)?;
        Self::prepare_landlock_with_launcher(
            cgroup,
            working_directory,
            executable,
            launcher,
            host_callback_port,
            plugin_endpoint_port,
            REQUIRED_LANDLOCK_ABI,
        )
    }

    fn prepare_landlock_with_launcher(
        cgroup: CgroupDirectory,
        working_directory: &Path,
        executable: &Path,
        launcher: Option<&Path>,
        host_callback_port: Option<u16>,
        plugin_endpoint_port: Option<u16>,
        required_landlock_abi: i32,
    ) -> io::Result<Self> {
        let abi = LandlockRuleset::abi_version()?;
        Self::prepare_landlock_with_launcher_for_abi(
            cgroup,
            working_directory,
            executable,
            launcher,
            host_callback_port,
            plugin_endpoint_port,
            abi,
            required_landlock_abi,
        )
    }

    #[cfg(test)]
    fn prepare_landlock_for_abi(
        cgroup: CgroupDirectory,
        working_directory: &Path,
        executable: &Path,
        host_callback_port: u16,
        plugin_endpoint_port: Option<u16>,
        abi: i32,
        required_landlock_abi: i32,
    ) -> io::Result<Self> {
        Self::prepare_landlock_with_launcher_for_abi(
            cgroup,
            working_directory,
            executable,
            None,
            Some(host_callback_port),
            plugin_endpoint_port,
            abi,
            required_landlock_abi,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_landlock_with_launcher_for_abi(
        cgroup: CgroupDirectory,
        working_directory: &Path,
        executable: &Path,
        launcher: Option<&Path>,
        host_callback_port: Option<u16>,
        plugin_endpoint_port: Option<u16>,
        abi: i32,
        required_landlock_abi: i32,
    ) -> io::Result<Self> {
        if abi < required_landlock_abi {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("Landlock ABI {required_landlock_abi} is required, found {abi}"),
            ));
        }

        let ruleset = LandlockRuleset::create(SIDECAR_SCOPED_ACCESS)?;
        let cgroup_membership = CgroupMembership::open(cgroup.path())?;
        ruleset.add_path_rule(working_directory, WORKING_DIRECTORY_ACCESS)?;
        ruleset.add_path_rule(executable, FS_EXECUTE | FS_READ_FILE)?;
        if let Some(parent) = executable.parent() {
            ruleset.add_path_rule(parent, RUNTIME_DIRECTORY_ACCESS)?;
        }
        if let Some(launcher) = launcher {
            ruleset.add_path_rule(launcher, FS_EXECUTE | FS_READ_FILE)?;
            if let Some(parent) = launcher.parent() {
                ruleset.add_path_rule(parent, RUNTIME_DIRECTORY_ACCESS)?;
            }
        }

        for runtime_path in RUNTIME_PATHS {
            let runtime_path = Path::new(runtime_path);
            if runtime_path.exists() {
                let access = if runtime_path.is_dir() {
                    RUNTIME_DIRECTORY_ACCESS
                } else {
                    FS_READ_FILE
                };
                ruleset.add_path_rule(runtime_path, access)?;
            }
        }

        if let Some(port) = host_callback_port {
            ruleset.add_network_rule(NET_CONNECT_TCP, port)?;
        }
        if let Some(port) = plugin_endpoint_port {
            ruleset.add_network_rule(NET_BIND_TCP, port)?;
        }

        Ok(Self {
            cgroup,
            cgroup_membership,
            ruleset: Some(ruleset),
            socket_policy: SIDECAR_SOCKET_POLICY,
        })
    }

    /// Installs a child callback that joins its cgroup and applies Landlock when configured.
    ///
    /// Keep this value alive until `command.spawn()` returns so the callback's captured raw file
    /// descriptors remain owned while the kernel executes it. The callback uses only async-signal-
    /// safe syscalls and a fixed stack buffer.
    pub fn install_in_child(&self, command: &mut Command) {
        let cgroup_procs_fd = self.cgroup_membership.as_raw_fd();
        let ruleset_fd = self.ruleset.as_ref().map(|ruleset| ruleset.as_raw_fd());
        let socket_policy = if ruleset_fd.is_some() {
            self.socket_policy
        } else {
            SocketPolicy::Unrestricted
        };
        // SAFETY: the pre-exec callback captures scalar descriptors that remain owned by
        // `PreparedEnforcement` until spawn returns and performs only the documented child setup.
        unsafe {
            command.as_std_mut().pre_exec(move || {
                CgroupMembership::write_current_process_id(cgroup_procs_fd)?;
                if let Some(ruleset_fd) = ruleset_fd {
                    ProcessSecurity::set_no_new_privs()?;
                    match socket_policy {
                        SocketPolicy::Unrestricted => {}
                        SocketPolicy::DenyAll => ProcessSecurity::deny_sockets()?,
                        SocketPolicy::StreamOnly => ProcessSecurity::deny_non_stream_sockets()?,
                    }
                    LandlockRuleset::restrict_child(ruleset_fd)?;
                }
                Ok(())
            });
        }
    }

    /// Transfers cgroup cleanup responsibility to the running generation.
    pub fn commit(self) -> Generation {
        Generation {
            cgroup_path: self.cgroup.into_generation_path(),
        }
    }
}

impl Generation {
    /// Kills every process still attached to this cgroup.
    ///
    /// # Errors
    /// Returns an error when the cgroup kill control is unavailable or cannot be written.
    pub fn terminate_all(&self) -> io::Result<()> {
        fs::write(self.cgroup_path.join("cgroup.kill"), b"1")
    }

    /// Reports whether any process remains in this cgroup.
    ///
    /// # Errors
    /// Returns an error if the kernel event file cannot be read or parsed.
    pub fn is_empty(&self) -> io::Result<bool> {
        let events = fs::read_to_string(self.cgroup_path.join("cgroup.events"))?;
        events
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next() == Some("populated")).then(|| fields.next())
            })
            .flatten()
            .map(|value| value == "0")
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "cgroup populated state is missing",
                )
            })
    }

    /// Reports whether the process or memory controller recorded a limit violation.
    ///
    /// # Errors
    /// Returns an error if the cgroup event files are unavailable or malformed.
    pub fn limits_exceeded(&self) -> io::Result<bool> {
        let memory_events = fs::read_to_string(self.cgroup_path.join("memory.events"))?;
        let process_events = fs::read_to_string(self.cgroup_path.join("pids.events"))?;
        Ok(
            Self::event_count_exceeded(&memory_events, &["max", "oom", "oom_kill"])?
                || Self::event_count_exceeded(&process_events, &["max"])?,
        )
    }

    /// Removes the cgroup after its sidecar process has stopped.
    pub fn cleanup(&self) {
        CgroupDirectory::remove(&self.cgroup_path);
    }

    fn event_count_exceeded(events: &str, keys: &[&str]) -> io::Result<bool> {
        let mut found = false;
        for line in events.lines() {
            let mut fields = line.split_whitespace();
            let Some(key) = fields.next() else {
                continue;
            };
            if !keys.contains(&key) {
                continue;
            }
            let count = fields
                .next()
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "cgroup event count is invalid")
                })?;
            found = true;
            if count > 0 {
                return Ok(true);
            }
        }
        if found {
            Ok(false)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "required cgroup event is missing",
            ))
        }
    }
}

#[cfg(test)]
#[path = "sandbox_linux_tests.rs"]
mod tests;
