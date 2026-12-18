use clap::Parser;
use clap::error::ErrorKind;
use flektor_app_cli::LocalHostRunner;
use flektor_app_cli::operations::{Cli, execute};
use std::env;
use std::iter::once as IterOnce;
use std::process::ExitCode;
use tokio::runtime::Builder as RuntimeBuilder;

fn main() -> ExitCode {
    if env::args().nth(1).as_deref() == Some("__local-host") {
        let runtime = match RuntimeBuilder::new_multi_thread()
            .enable_all()
            .thread_stack_size(8 * 1024 * 1024)
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                eprintln!("could not create local host runtime: {error}");
                return ExitCode::FAILURE;
            }
        };
        return runtime.block_on(async {
            match LocalHostRunner::run().await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("flektorctl local host: {error}");
                    ExitCode::FAILURE
                }
            }
        });
    }
    current_thread_main()
}

#[tokio::main(flavor = "current_thread")]
async fn current_thread_main() -> ExitCode {
    let args = env::args().skip(1);
    let cli = match Cli::try_parse_from(IterOnce("flektorctl".to_owned()).chain(args)) {
        Ok(cli) => cli,
        Err(error) => {
            let code = match error.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => 0,
                _ => 1,
            };
            let _ = error.print();
            return ExitCode::from(code);
        }
    };
    return match execute(cli).await {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(error.exit_code().as_u8())
        }
    };
}
