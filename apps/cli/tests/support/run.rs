use flektor_app_cli::operation_error::OperationError;
use flektor_app_cli::operations::{Cli, execute};
use flektor_app_cli::ui::console::Console;
use flektor_app_cli::ui::terminal::Terminal;

/// Runs one command as a script would, without a terminal, and returns what it printed.
pub async fn run(cli: Cli) -> Result<String, OperationError> {
    let (mut out, mut messages) = (Vec::new(), Vec::new());
    let mut input: &[u8] = &[];
    let mut console = Console::new(Terminal::piped(), &mut out, &mut messages, &mut input);
    execute(cli, &mut console).await?;
    Ok(String::from_utf8_lossy(&out).into_owned())
}
