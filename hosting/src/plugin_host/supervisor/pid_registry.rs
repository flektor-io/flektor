use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sysinfo::{
    Pid, Process, ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System, UpdateKind,
    get_current_pid,
};
use uuid::Uuid;

use super::files::valid_plugin_id;
use super::private_root::PrivateRoot;

const REGISTRY_EXTENSION: &str = "pid";
const MAX_RECORD_BYTES: u64 = 16 * 1024;
const EXIT_WAIT: Duration = Duration::from_secs(5);
const EXIT_POLL: Duration = Duration::from_millis(10);
const RECORD_VERSION: u8 = 2;

/// Persists sidecar identities beside their private working directories for crash recovery.
pub(super) struct PluginPidRegistry {
    root: PrivateRoot,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct SweepReport {
    pub(super) terminated_processes: usize,
    pub(super) removed_directories: usize,
    pub(super) skipped_processes: usize,
    pub(super) failures: usize,
    pub(super) untrusted_records: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct ProcessRecord {
    version: u8,
    plugin_id: String,
    pid: u32,
    boot_id: Option<String>,
    start_time: u64,
    executable: PathBuf,
    working_directory: PathBuf,
    owner_pid: u32,
    owner_start_time: u64,
}

impl ProcessRecord {
    fn canonical_executable(path: &Path) -> PathBuf {
        path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
    }

    /// Identifies the running system, because Linux start times restart at each boot.
    fn current_boot_id() -> Option<String> {
        #[cfg(target_os = "linux")]
        {
            fs::read_to_string("/proc/sys/kernel/random/boot_id")
                .ok()
                .map(|value| value.trim().to_owned())
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    /// Returns a start time that a clock adjustment cannot change.
    ///
    /// Linux derives the wall-clock value from a boot time that moves with the system clock, so
    /// this reads the kernel value in clock ticks since boot.
    fn start_time_of(process: &Process) -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let stat = fs::read(format!("/proc/{}/stat", process.pid())).ok()?;
            Self::start_ticks(&String::from_utf8_lossy(&stat))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Some(process.start_time())
        }
    }

    /// Reads field 22 of `/proc/<pid>/stat`. The name in field 2 can contain spaces and `)`.
    #[cfg(target_os = "linux")]
    fn start_ticks(stat: &str) -> Option<u64> {
        let (_, fields) = stat.rsplit_once(')')?;
        fields.split_ascii_whitespace().nth(19)?.parse().ok()
    }

    fn sidecar_is_running(&self, system: &System) -> bool {
        system
            .process(Pid::from_u32(self.pid))
            .is_some_and(|process| {
                process.status() != ProcessStatus::Zombie
                    && self.boot_id == Self::current_boot_id()
                    && Self::start_time_of(process) == Some(self.start_time)
                    && process
                        .exe()
                        .is_some_and(|path| Self::canonical_executable(path) == self.executable)
            })
    }

    fn owner_is_running(&self, system: &System) -> bool {
        system
            .process(Pid::from_u32(self.owner_pid))
            .is_some_and(|process| {
                self.boot_id == Self::current_boot_id()
                    && Self::start_time_of(process) == Some(self.owner_start_time)
            })
    }
}

fn read_record_bytes(path: &Path, owner_uid: Option<u32>) -> io::Result<Option<Vec<u8>>> {
    let before = fs::symlink_metadata(path)?;
    if !before.file_type().is_file()
        || before.len() > MAX_RECORD_BYTES
        || !trusted_record_metadata(&before, owner_uid)
    {
        return Ok(None);
    }

    let file = File::open(path)?;
    let opened = file.metadata()?;
    let after = fs::symlink_metadata(path)?;
    if !after.file_type().is_file()
        || opened.len() > MAX_RECORD_BYTES
        || !trusted_record_metadata(&opened, owner_uid)
        || !trusted_record_metadata(&after, owner_uid)
        || !same_file(&before, &opened)
        || !same_file(&opened, &after)
    {
        return Ok(None);
    }

    let mut contents = Vec::with_capacity(before.len() as usize);
    file.take(MAX_RECORD_BYTES + 1).read_to_end(&mut contents)?;
    if contents.len() as u64 > MAX_RECORD_BYTES {
        return Ok(None);
    }
    Ok(Some(contents))
}

fn trusted_record_metadata(metadata: &fs::Metadata, owner_uid: Option<u32>) -> bool {
    #[cfg(unix)]
    {
        owner_uid.is_some_and(|uid| metadata.uid() == uid && (metadata.mode() & 0o022) == 0)
    }
    #[cfg(not(unix))]
    {
        let _ = owner_uid;
        metadata.is_file()
    }
}

fn same_file(first: &fs::Metadata, second: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        first.dev() == second.dev() && first.ino() == second.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = (first, second);
        true
    }
}

impl PluginPidRegistry {
    pub(super) fn new(root: PrivateRoot) -> Self {
        Self { root }
    }

    pub(super) fn record(
        &self,
        plugin_id: &str,
        pid: u32,
        working_directory: &Path,
    ) -> io::Result<PathBuf> {
        if !valid_plugin_id(plugin_id)
            || !self.owns_working_directory(working_directory, plugin_id)
            || !self.has_owned_working_directory(working_directory)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sidecar identity or working directory is invalid",
            ));
        }
        let pid = Pid::from_u32(pid);
        let owner_pid = get_current_pid()
            .map_err(|error| io::Error::other(format!("current process id: {error}")))?;
        let mut system = System::new().map_err(io::Error::other)?;
        let pids = [pid, owner_pid];
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&pids),
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
        );
        let sidecar = system.process(pid).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "sidecar process disappeared before registration",
            )
        })?;
        let executable = sidecar.exe().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "sidecar executable is unavailable")
        })?;
        let owner = system.process(owner_pid).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "host process metadata is unavailable",
            )
        })?;
        let start_time = ProcessRecord::start_time_of(sidecar).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "sidecar start time is unavailable")
        })?;
        let owner_start_time = ProcessRecord::start_time_of(owner).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "host start time is unavailable")
        })?;
        let record = ProcessRecord {
            version: RECORD_VERSION,
            plugin_id: plugin_id.into(),
            pid: pid.as_u32(),
            boot_id: ProcessRecord::current_boot_id(),
            start_time,
            executable: ProcessRecord::canonical_executable(executable),
            working_directory: working_directory.to_path_buf(),
            owner_pid: owner_pid.as_u32(),
            owner_start_time,
        };
        self.write_record(&record)
    }

    pub(super) fn remove(&self, plugin_id: &str, path: &Path) -> io::Result<()> {
        if path.parent() != Some(self.root.path()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sidecar registry record is outside its root",
            ));
        }
        let contents = match read_record_bytes(path, self.root.owner_uid())? {
            Some(contents) => contents,
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "sidecar registry record is not trusted",
                ));
            }
        };
        let record: ProcessRecord = serde_json::from_slice(&contents)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if record.plugin_id != plugin_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sidecar registry record belongs to another plugin",
            ));
        }
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) fn sweep_stale(&self) -> SweepReport {
        let mut report = SweepReport::default();
        let mut records = match self.read_records(&mut report) {
            Ok(records) => records,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return report,
            Err(_) => {
                report.failures += 1;
                return report;
            }
        };
        records.retain(|(_, record)| {
            let trusted = record.version == RECORD_VERSION
                && valid_plugin_id(&record.plugin_id)
                && self.owns_working_directory(&record.working_directory, &record.plugin_id)
                && self.has_owned_working_directory(&record.working_directory);
            if !trusted {
                report.untrusted_records += 1;
            }
            trusted
        });
        if records.is_empty() {
            return report;
        }
        let mut requested_pids = HashSet::with_capacity(records.len() * 2);
        for (_, record) in &records {
            requested_pids.insert(Pid::from_u32(record.pid));
            requested_pids.insert(Pid::from_u32(record.owner_pid));
        }
        let requested_pids = requested_pids.into_iter().collect::<Vec<_>>();
        let mut system = match System::new() {
            Ok(system) => system,
            Err(_) => {
                report.failures += 1;
                return report;
            }
        };
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&requested_pids),
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
        );

        for (record_path, record) in records {
            let pid = Pid::from_u32(record.pid);
            let sidecar_matches = record.sidecar_is_running(&system);
            let owner_matches = record.owner_is_running(&system);
            if sidecar_matches && owner_matches {
                report.skipped_processes += 1;
                continue;
            }
            if sidecar_matches {
                if !system.process(pid).is_some_and(|process| process.kill()) {
                    report.skipped_processes += 1;
                    continue;
                }
                if !Self::wait_for_exit(&mut system, pid, &record) {
                    report.skipped_processes += 1;
                    continue;
                }
                report.terminated_processes += 1;
            } else if system
                .process(pid)
                .is_some_and(|process| process.status() != ProcessStatus::Zombie)
            {
                report.skipped_processes += 1;
            }
            match Self::remove_working_directory(&record.working_directory) {
                Ok(removed) => report.removed_directories += usize::from(removed),
                Err(_) => {
                    report.failures += 1;
                    continue;
                }
            }
            if self.remove(&record.plugin_id, &record_path).is_err() {
                report.failures += 1;
            }
        }
        report
    }

    fn write_record(&self, record: &ProcessRecord) -> io::Result<PathBuf> {
        let record_path = self.root.path().join(format!(
            "{}-{}.{}",
            record.plugin_id,
            Uuid::new_v4(),
            REGISTRY_EXTENSION
        ));
        let temporary_path = record_path.with_extension("pid.tmp");
        let contents = serde_json::to_vec(record)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut temporary_file = options.open(&temporary_path)?;
        temporary_file.write_all(&contents)?;
        temporary_file.sync_all()?;
        drop(temporary_file);
        if let Err(error) = fs::rename(&temporary_path, &record_path) {
            let _ = fs::remove_file(temporary_path);
            return Err(error);
        }
        Ok(record_path)
    }

    fn read_records(&self, report: &mut SweepReport) -> io::Result<Vec<(PathBuf, ProcessRecord)>> {
        let mut records = Vec::new();
        for entry in fs::read_dir(self.root.path())? {
            let entry = entry?;
            let record_path = entry.path();
            if record_path.extension().and_then(|value| value.to_str()) != Some(REGISTRY_EXTENSION)
            {
                continue;
            }
            let contents = match read_record_bytes(&record_path, self.root.owner_uid()) {
                Ok(Some(contents)) => contents,
                Ok(None) => {
                    report.untrusted_records += 1;
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    report.untrusted_records += 1;
                    continue;
                }
                Err(error) => return Err(error),
            };
            match serde_json::from_slice(&contents) {
                Ok(record) => records.push((record_path, record)),
                Err(_) => report.untrusted_records += 1,
            }
        }
        Ok(records)
    }

    fn owns_working_directory(&self, path: &Path, plugin_id: &str) -> bool {
        let expected_prefix = format!("flektor-plugin-{plugin_id}-");
        path.parent() == Some(self.root.path())
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&expected_prefix))
    }

    fn has_owned_working_directory(&self, path: &Path) -> bool {
        let Ok(metadata) = fs::symlink_metadata(path) else {
            return false;
        };
        let is_directory = metadata.is_dir() && !metadata.file_type().is_symlink();
        #[cfg(unix)]
        {
            is_directory
                && self
                    .root
                    .owner_uid()
                    .is_some_and(|owner_uid| metadata.uid() == owner_uid)
        }
        #[cfg(not(unix))]
        {
            is_directory
        }
    }

    fn remove_working_directory(path: &Path) -> io::Result<bool> {
        match fs::remove_dir_all(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn wait_for_exit(system: &mut System, pid: Pid, record: &ProcessRecord) -> bool {
        let deadline = Instant::now() + EXIT_WAIT;
        loop {
            system.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
            );
            if !record.sidecar_is_running(system) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(EXIT_POLL);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::fs;
    use std::io;
    use std::path::PathBuf;
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};
    use sysinfo::{
        Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind, get_current_pid,
    };
    use uuid::Uuid;

    use super::{EXIT_WAIT, PluginPidRegistry, ProcessRecord, RECORD_VERSION};
    use crate::plugin_host::supervisor::private_root::PrivateRoot;

    struct RegistryWorkspace {
        root: PathBuf,
    }

    impl RegistryWorkspace {
        fn new() -> io::Result<Self> {
            let root = env::temp_dir().join(format!("flektor-plugin-registry-{}", Uuid::new_v4()));
            fs::create_dir_all(&root)?;
            Ok(Self { root })
        }

        fn working_directory(&self, plugin_id: &str) -> io::Result<PathBuf> {
            let working_directory = self
                .root
                .join(format!("flektor-plugin-{plugin_id}-{}", Uuid::new_v4()));
            fs::create_dir_all(&working_directory)?;
            Ok(working_directory)
        }

        fn registry(&self) -> PluginPidRegistry {
            let root = PrivateRoot::open(Some(&self.root)).expect("verified registry root");
            PluginPidRegistry::new(root)
        }

        fn record(plugin_id: &str, working_directory: PathBuf) -> ProcessRecord {
            ProcessRecord {
                version: RECORD_VERSION,
                plugin_id: plugin_id.into(),
                pid: 1,
                boot_id: ProcessRecord::current_boot_id(),
                start_time: 1,
                executable: PathBuf::from("/bin/true"),
                working_directory,
                owner_pid: 1,
                owner_start_time: 1,
            }
        }
    }

    impl Drop for RegistryWorkspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    struct PidRegistryFixture;

    impl PidRegistryFixture {
        fn child_process() -> io::Result<Child> {
            let mut child = Command::new(env::current_exe()?)
            .arg("--exact")
            .arg("plugin_host::supervisor::pid_registry::tests::process_registry_child_waits_for_parent")
            .arg("--nocapture")
            .env("FLEKTOR_PID_REGISTRY_CHILD", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if child.try_wait()?.is_none() {
                    return Ok(child);
                }
                thread::yield_now();
            }
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "registry child did not stay alive",
            ))
        }

        /// Waits because a killed process can only be reaped after its last thread ends.
        fn exit_status(child: &mut Child) -> Option<ExitStatus> {
            let deadline = Instant::now() + EXIT_WAIT;
            loop {
                let status = child.try_wait().expect("inspect the sidecar process");
                if status.is_some() || Instant::now() >= deadline {
                    return status;
                }
                thread::yield_now();
            }
        }

        fn process_details(pid: u32) -> io::Result<(u64, PathBuf)> {
            let pid = Pid::from_u32(pid);
            let mut system = System::new().map_err(io::Error::other)?;
            system.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
            );
            let process = system.process(pid).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "process metadata is unavailable")
            })?;
            let executable = process.exe().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "process executable is unavailable")
            })?;
            let start_time = ProcessRecord::start_time_of(process).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "process start time is unavailable")
            })?;
            Ok((start_time, executable.to_path_buf()))
        }

        fn write_record(
            registry: &PluginPidRegistry,
            plugin_id: &str,
            pid: u32,
            start_time: u64,
            executable: PathBuf,
            working_directory: PathBuf,
        ) -> io::Result<PathBuf> {
            let owner_pid =
                get_current_pid().map_err(|error| io::Error::other(error.to_string()))?;
            let (owner_start_time, _) = Self::process_details(owner_pid.as_u32())?;
            registry.write_record(&ProcessRecord {
                version: RECORD_VERSION,
                plugin_id: plugin_id.into(),
                pid,
                boot_id: ProcessRecord::current_boot_id(),
                start_time,
                executable,
                working_directory,
                owner_pid: owner_pid.as_u32(),
                owner_start_time: owner_start_time.wrapping_add(1),
            })
        }
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "The re-executed child test process reads its role marker from the environment."
    )]
    fn process_registry_child_waits_for_parent() {
        // Arrange
        let is_child = env::var_os("FLEKTOR_PID_REGISTRY_CHILD").is_some();

        // Act
        if is_child {
            loop {
                thread::park_timeout(Duration::from_secs(60));
            }
        }

        // Assert
        assert!(!is_child);
    }

    #[test]
    fn sweep_stale_terminates_matching_processes_and_removes_directories() {
        // Arrange
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let working_directory = workspace
            .working_directory("matching")
            .expect("sidecar working directory");
        let mut child = PidRegistryFixture::child_process().expect("sidecar fixture process");
        let pid = child.id();
        let (start_time, executable) =
            PidRegistryFixture::process_details(pid).expect("sidecar identity");
        let registry = workspace.registry();
        registry
            .write_record(&ProcessRecord {
                version: RECORD_VERSION,
                plugin_id: "matching".into(),
                pid,
                boot_id: ProcessRecord::current_boot_id(),
                start_time,
                executable: ProcessRecord::canonical_executable(&executable),
                working_directory: working_directory.clone(),
                owner_pid: u32::MAX,
                owner_start_time: 0,
            })
            .expect("persist sidecar record");

        // Act
        let report = registry.sweep_stale();
        let swept_status = PidRegistryFixture::exit_status(&mut child);
        // A sidecar that survived the sweep would otherwise outlive this test.
        let _ = child.kill();
        let _ = child.wait();

        // Assert
        assert!(swept_status.is_some_and(|status| !status.success()));
        assert_eq!(report.terminated_processes, 1);
        assert_eq!(report.removed_directories, 1);
        assert!(!working_directory.exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn start_ticks_skip_a_process_name_with_spaces_and_parentheses() {
        // Arrange
        let stat = "42 (a) b (c) S 1 42 42 0 -1 4194560 1 0 0 0 1 2 0 0 20 0 3 0 987654 1000 5";

        // Act
        let ticks = ProcessRecord::start_ticks(stat);

        // Assert
        assert_eq!(ticks, Some(987_654));
    }

    #[test]
    fn sweep_does_not_terminate_a_process_recorded_in_another_boot() {
        // Arrange
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let working_directory = workspace
            .working_directory("rebooted")
            .expect("sidecar working directory");
        let mut child = PidRegistryFixture::child_process().expect("unrelated process");
        let (start_time, executable) =
            PidRegistryFixture::process_details(child.id()).expect("process identity");
        let registry = workspace.registry();
        registry
            .write_record(&ProcessRecord {
                version: RECORD_VERSION,
                plugin_id: "rebooted".into(),
                pid: child.id(),
                boot_id: Some("another-boot".into()),
                start_time,
                executable: ProcessRecord::canonical_executable(&executable),
                working_directory,
                owner_pid: u32::MAX,
                owner_start_time: 0,
            })
            .expect("persist sidecar record");

        // Act
        let report = registry.sweep_stale();
        let status = child.try_wait().expect("inspect the unrelated process");
        let _ = child.kill();
        let _ = child.wait();

        // Assert
        assert!(status.is_none());
        assert_eq!(report.terminated_processes, 0);
        assert_eq!(report.skipped_processes, 1);
    }

    #[test]
    fn sweep_stale_skips_a_reused_pid() {
        // Arrange
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let working_directory = workspace
            .working_directory("reused")
            .expect("stale sidecar working directory");
        let pid = get_current_pid().expect("current process id");
        let (start_time, executable) =
            PidRegistryFixture::process_details(pid.as_u32()).expect("current process identity");
        let registry = workspace.registry();
        PidRegistryFixture::write_record(
            &registry,
            "reused",
            pid.as_u32(),
            start_time.wrapping_add(1),
            executable,
            working_directory.clone(),
        )
        .expect("persist stale process record");

        // Act
        let report = registry.sweep_stale();
        let (current_start_time, current_executable) =
            PidRegistryFixture::process_details(pid.as_u32())
                .expect("current process remains inspectable");

        // Assert
        assert_eq!(report.skipped_processes, 1);
        assert_eq!(report.terminated_processes, 0);
        assert_eq!(current_start_time, start_time);
        assert_eq!(
            current_executable,
            env::current_exe().expect("test executable")
        );
        assert!(!working_directory.exists());
    }

    #[cfg(unix)]
    #[test]
    fn sweep_skips_and_counts_a_symlinked_record() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let target = workspace.root.with_extension("record");
        fs::write(&target, b"{}").expect("write symlink target");
        let link = registry.root.path().join("forged.pid");
        symlink(&target, &link).expect("create record symlink");

        let report = registry.sweep_stale();

        assert_eq!(report.untrusted_records, 1);
        assert!(link.exists());
        fs::remove_file(target).expect("remove symlink target");
    }

    #[test]
    fn sweep_skips_and_counts_an_oversized_record() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let path = registry.root.path().join("oversized.pid");
        fs::write(&path, vec![b'x'; 16 * 1024 + 1]).expect("write oversized record");

        let report = registry.sweep_stale();

        assert_eq!(report.untrusted_records, 1);
        assert!(path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn sweep_skips_and_counts_a_record_with_group_write() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let path = registry.root.path().join("group-write.pid");
        fs::write(&path, b"{}").expect("write registry fixture");
        let mut permissions = fs::metadata(&path).expect("record metadata").permissions();
        permissions.set_mode(0o620);
        fs::set_permissions(&path, permissions).expect("make record group-writable");

        let report = registry.sweep_stale();

        assert_eq!(report.untrusted_records, 1);
        assert!(path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn sweep_skips_and_counts_a_record_whose_working_directory_is_a_symlink() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let working_directory = workspace
            .working_directory("forged")
            .expect("sidecar working directory");
        let outside = workspace.root.with_extension("outside");
        fs::create_dir(&outside).expect("create outside directory");
        registry
            .write_record(&RegistryWorkspace::record(
                "forged",
                working_directory.clone(),
            ))
            .expect("write valid registry record");
        fs::remove_dir_all(&working_directory).expect("remove real working directory");
        symlink(&outside, &working_directory).expect("replace working directory with symlink");

        let report = registry.sweep_stale();

        assert_eq!(report.untrusted_records, 1);
        assert!(outside.exists());
        fs::remove_dir_all(outside).expect("remove outside directory");
    }

    #[cfg(unix)]
    #[test]
    fn write_record_creates_the_file_with_mode_0600() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let working_directory = workspace
            .working_directory("mode")
            .expect("sidecar working directory");
        let path = registry
            .write_record(&RegistryWorkspace::record("mode", working_directory))
            .expect("write private registry record");
        let mode = fs::metadata(path)
            .expect("record metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(mode, 0o600);
    }

    #[test]
    fn persisted_process_record_does_not_contain_the_launch_token() {
        let workspace = RegistryWorkspace::new().expect("temporary registry workspace");
        let registry = workspace.registry();
        let launch_token = "launch-token-sentinel";
        let working_directory = registry
            .root
            .path()
            .join("flektor-plugin-plugin-instance-identifier");
        fs::create_dir(&working_directory).expect("create sidecar working directory");
        let executable = working_directory.join("verified-plugin");
        let record = RegistryWorkspace::record("plugin", working_directory);
        let record = ProcessRecord {
            executable,
            ..record
        };
        let path = registry
            .write_record(&record)
            .expect("persist process record");
        let contents = fs::read_to_string(path).expect("read process record");

        assert!(!contents.contains(launch_token));
        assert!(contents.contains("instance-identifier"));
        assert!(contents.contains("verified-plugin"));
    }
}
