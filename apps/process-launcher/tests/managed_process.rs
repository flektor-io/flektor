use serde_json::Value;
use std::env::{self, var_os};
use std::error::Error;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{self, Command, Stdio};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[cfg(target_os = "macos")]
const LOOPBACK_LIBRARY_NAME: &str = "libflektor_host_loopback.dylib";
#[cfg(all(unix, not(target_os = "macos")))]
const LOOPBACK_LIBRARY_NAME: &str = "libflektor_host_loopback.so";
#[cfg(target_os = "windows")]
const LOOPBACK_LIBRARY_NAME: &str = "flektor_host_loopback.dll";

#[test]
fn thin_launcher_runs_managed_protocol_against_the_sibling_bridge_library()
-> Result<(), Box<dyn Error>> {
    // Arrange
    let test_directory = TestDirectory::new()?;
    let launcher = Path::new(env!("CARGO_BIN_EXE_flektor-process-host"));
    let library = match var_os("FLEKTOR_LOOPBACK_LIBRARY") {
        Some(library) => PathBuf::from(library),
        None => current_test_library()?,
    };
    let staged_launcher = test_directory.path().join(launcher_name());
    fs::copy(launcher, &staged_launcher)?;
    fs::copy(library, test_directory.path().join(LOOPBACK_LIBRARY_NAME))?;

    // Act
    let started = Instant::now();
    let mut child = Command::new(staged_launcher)
        .arg("__managed-loopback-host")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("managed process stdin is unavailable"))?;
    stdin.write_all(b"{}\n")?;
    stdin.flush()?;
    let mut readiness = String::new();
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("managed process stdout is unavailable"))?;
    BufReader::new(stdout).read_line(&mut readiness)?;
    let readiness: Value = serde_json::from_str(&readiness)?;
    assert_eq!(readiness["protocol"], "flektor.loopback-host.v1");
    assert_eq!(readiness["version"], "1");
    assert!(
        readiness["endpoint"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        readiness["token"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    eprintln!(
        "managed process launcher readiness: {:.1} ms",
        started.elapsed().as_secs_f64() * 1000.0
    );
    stdin.write_all(b"{\"command\":\"shutdown\"}\n")?;
    stdin.flush()?;
    drop(stdin);
    let status = child.wait()?;

    // Assert
    assert!(status.success());
    Ok(())
}

fn current_test_library() -> io::Result<PathBuf> {
    let executable = env::current_exe()?;
    executable
        .ancestors()
        .skip(1)
        .find_map(|profile_directory| {
            let dependency_library = profile_directory.join("deps").join(LOOPBACK_LIBRARY_NAME);
            if dependency_library.is_file() {
                return Some(dependency_library);
            }
            let build_directory = profile_directory.join("build").join("flektor-app-loopback");
            fs::read_dir(build_directory)
                .ok()?
                .filter_map(Result::ok)
                .find_map(|entry| {
                    let library = entry.path().join("out").join(LOOPBACK_LIBRARY_NAME);
                    library.is_file().then_some(library)
                })
        })
        .ok_or_else(|| {
            io::Error::other("Cargo did not place the loopback library in its profile output")
        })
}

fn launcher_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "flektor-process-host.exe"
    } else {
        "flektor-process-host"
    }
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> io::Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let path = env::temp_dir().join(format!(
            "flektor-process-host-test-{}-{nonce}",
            process::id()
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
