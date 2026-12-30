use std::env;
use std::io::{stderr as IoStderr, stdin as IoStdin, stdout as IoStdout};
use std::iter::once as IterOnce;
use std::panic::resume_unwind;
use std::process::ExitCode;
use std::thread::Builder as ThreadBuilder;

use anstream::AutoStream;
use clap::Parser;
use flektor_app_cli::LocalHostRunner;
use flektor_app_cli::operation_error::OperationError;
use flektor_app_cli::operations::{Cli, execute};
use flektor_app_cli::ui::console::Console;
use flektor_app_cli::ui::terminal::Terminal;
use tokio::runtime::Builder as RuntimeBuilder;

const COMMAND_STACK_BYTES: usize = 8 * 1024 * 1024;

fn main() -> ExitCode {
    if env::args().nth(1).as_deref() == Some("__local-host") {
        let runtime = match RuntimeBuilder::new_multi_thread()
            .enable_all()
            .thread_stack_size(COMMAND_STACK_BYTES)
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
    // Windows gives the main thread 1 MiB, which debug builds exceed.
    match ThreadBuilder::new()
        .name("flektorctl".into())
        .stack_size(COMMAND_STACK_BYTES)
        .spawn(current_thread_main)
    {
        Ok(command) => command.join().unwrap_or_else(|panic| resume_unwind(panic)),
        Err(error) => {
            eprintln!("could not start the command: {error}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn current_thread_main() -> ExitCode {
    let cli = match Cli::try_parse_from(IterOnce("flektorctl".into()).chain(env::args_os().skip(1)))
    {
        Ok(cli) => cli,
        Err(error) => {
            let _ = error.print();
            return ExitCode::from(u8::from(error.use_stderr()));
        }
    };
    let terminal = Terminal::detect(cli.display_flags());
    let json_errors = cli.wants_json();
    let command = cli.command.name();
    // The terminal checks already decided whether to write escape codes, so none are removed here.
    let mut out = AutoStream::always(IoStdout());
    let mut messages = AutoStream::always(IoStderr());
    let mut input = IoStdin().lock();
    let mut console = Console::new(terminal, &mut out, &mut messages, &mut input);
    match execute(cli, &mut console).await {
        Ok(code) => ExitCode::from(code.as_u8()),
        Err(OperationError::OutputClosed) => ExitCode::SUCCESS,
        Err(error) => {
            if json_errors {
                console.raw_message(&error.to_json(command).to_string());
            } else {
                console.error(&error);
            }
            ExitCode::from(error.exit_code().as_u8())
        }
    }
}
