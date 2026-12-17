use std::env::var as EnvVar;
use std::process::exit as ProcessExit;
use std::thread;

fn main() {
    if EnvVar("FLEKTOR_TRUSTED_SIDECAR").ok().as_deref() != Some("1") {
        ProcessExit(64);
    }

    loop {
        thread::park();
    }
}
