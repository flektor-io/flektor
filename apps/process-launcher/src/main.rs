use loader::run;
use std::process::ExitCode;

#[allow(unsafe_code)]
mod loader;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("flektor-process-host: {error}");
            ExitCode::FAILURE
        }
    }
}
