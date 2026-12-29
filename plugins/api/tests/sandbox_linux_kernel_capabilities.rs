#![cfg(all(target_os = "linux", feature = "security-test-support"))]

use std::env;
use std::fs;
use std::path::Path;

use flektor_plugin_sdk::sandbox_linux::kernel_probe_landlock_abi_version;

const REQUIRED_CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];

#[test]
fn records_kernel_capabilities() {
    let landlock_abi = match kernel_probe_landlock_abi_version() {
        Ok(version) => version.to_string(),
        Err(error) => format!("unavailable ({})", error.kind()),
    };
    println!("Landlock ABI: {landlock_abi}");

    let mounts = fs::read_to_string("/proc/mounts").unwrap_or_default();
    let cgroup_mount = mounts.lines().find_map(|line| {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        (fields.get(2) == Some(&"cgroup2")).then(|| fields[1].replace("\\040", " "))
    });
    println!("cgroup v2 mounted: {}", cgroup_mount.is_some());

    let cgroup_root = env::var_os("FLEKTOR_PLUGIN_CGROUP_ROOT")
        .map(Into::into)
        .or_else(|| {
            cgroup_mount
                .as_ref()
                .map(|mount| Path::new(mount).join("flektor"))
        });
    let subtree_control = cgroup_root
        .as_ref()
        .and_then(|root| fs::read_to_string(root.join("cgroup.subtree_control")).ok());
    for controller in REQUIRED_CONTROLLERS {
        let delegated = subtree_control.as_deref().is_some_and(|value| {
            value
                .split_whitespace()
                .any(|enabled| enabled.trim_start_matches('+') == controller)
        });
        println!("cgroup controller {controller} delegated: {delegated}");
    }

    let kernel_release = fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|release| release.trim().to_owned())
        .unwrap_or_else(|_| "unavailable".into());
    println!("uname -r: {kernel_release}");

    let userns_policy =
        fs::read_to_string("/proc/sys/kernel/apparmor_restrict_unprivileged_userns")
            .map(|value| value.trim().to_owned())
            .unwrap_or_else(|_| "unavailable".into());
    println!("kernel.apparmor_restrict_unprivileged_userns: {userns_policy}");

    let proc_options = mounts.lines().find_map(|line| {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        (fields.get(1) == Some(&"/proc")).then_some(fields.get(3).copied().unwrap_or_default())
    });
    let hidepid = proc_options
        .and_then(|options| {
            options
                .split(',')
                .find(|option| option.starts_with("hidepid="))
        })
        .unwrap_or("not set");
    println!("/proc hidepid: {hidepid}");
}
