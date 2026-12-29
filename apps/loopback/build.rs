use std::env;
use std::process::Command;

#[expect(
    clippy::expect_used,
    reason = "Cargo sets TARGET for every build-script invocation."
)]
fn main() {
    println!("cargo:rerun-if-env-changed=FLEKTOR_SOURCE_REVISION");
    let target = env::var("TARGET").expect("Cargo provides the target triple");
    println!("cargo:rustc-env=FLEKTOR_HOST_TARGET={target}");
    if target.ends_with("-apple-darwin") {
        // The linker records the output path by default, which exposes the directory of the builder.
        println!(
            "cargo:rustc-cdylib-link-arg=-Wl,-install_name,@rpath/libflektor_host_loopback.dylib"
        );
    }

    let revision = env::var("FLEKTOR_SOURCE_REVISION")
        .ok()
        .or_else(|| {
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .output()
                .ok()
                .filter(|output| output.status.success())
                .and_then(|output| String::from_utf8(output.stdout).ok())
                .map(|revision| revision.trim().to_owned())
                .filter(|revision| !revision.is_empty())
        })
        .unwrap_or_else(|| "unknown".into());
    println!("cargo:rustc-env=FLEKTOR_SOURCE_REVISION={revision}");
}
