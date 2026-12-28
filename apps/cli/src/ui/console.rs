use std::io::{BufRead, Error as IoError, ErrorKind as IoErrorKind, Write};

use crate::operation_error::OperationError;
use crate::ui::status::{Tone, heading};
use crate::ui::terminal::Terminal;

/// The streams of one command. Results go to `out`; notices and questions go to `messages`.
pub struct Console<'a> {
    pub terminal: Terminal,
    out: &'a mut dyn Write,
    messages: &'a mut dyn Write,
    input: &'a mut dyn BufRead,
}

/// One change that needs the user's approval.
pub struct Confirmation<'a> {
    pub title: &'a str,
    pub details: &'a [(&'static str, String)],
    /// The text the user must type. Without it, `y` is enough.
    pub typed: Option<&'a str>,
}

impl<'a> Console<'a> {
    pub fn new(
        terminal: Terminal,
        out: &'a mut dyn Write,
        messages: &'a mut dyn Write,
        input: &'a mut dyn BufRead,
    ) -> Self {
        Self {
            terminal,
            out,
            messages,
            input,
        }
    }

    /// Prints one result and flushes it, so a reader sees each event when it happens.
    pub fn result(&mut self, text: &str) -> Result<(), OperationError> {
        writeln!(self.out, "{text}")
            .and_then(|()| self.out.flush())
            .map_err(|error| Self::write_error(&error))
    }

    /// Replaces the last `previous` lines with `text`.
    pub fn redraw(&mut self, previous: usize, text: &str) -> Result<(), OperationError> {
        let erase = if previous == 0 {
            String::new()
        } else {
            ["\u{1b}[", &previous.to_string(), "A\u{1b}[0J"].concat()
        };
        write!(self.out, "{erase}{text}")
            .and_then(|()| self.out.flush())
            .map_err(|error| Self::write_error(&error))
    }

    /// Prints a notice or a next step. A failure here must not hide the command result.
    pub fn notice(&mut self, text: &str) {
        if !self.terminal.quiet {
            let _ = writeln!(self.messages, "{text}");
        }
    }

    pub fn error(&mut self, error: &OperationError) {
        let label = Tone::Bad.paint("error:", self.terminal.message_color);
        let _ = writeln!(self.messages, "{label} {error}");
        if let Some(hint) = error.hint() {
            let hint = hint.replace('\n', "\n  ");
            let _ = writeln!(self.messages, "\n  {hint}");
        }
    }

    pub fn raw_message(&mut self, text: &str) {
        let _ = writeln!(self.messages, "{text}");
    }

    pub fn read_input(&mut self) -> Result<String, OperationError> {
        let mut contents = String::new();
        self.input
            .read_to_string(&mut contents)
            .map_err(|_| OperationError::Usage("standard input could not be read as text"))?;
        Ok(contents)
    }

    pub fn confirm(&mut self, request: &Confirmation<'_>) -> Result<bool, OperationError> {
        let width = request
            .details
            .iter()
            .map(|(name, _)| name.len())
            .max()
            .unwrap_or_default();
        let title = heading(request.title, self.terminal.message_color);
        let mut lines = vec![title, String::new()];
        for (name, value) in request.details {
            lines.push(["  ", name, &" ".repeat(width - name.len() + 3), value].concat());
        }
        lines.push(String::new());
        lines.push(match request.typed {
            Some(expected) => ["Type \"", expected, "\" to continue: "].concat(),
            None => "Continue? [y/N] ".into(),
        });
        write!(self.messages, "{}", lines.join("\n"))
            .and_then(|()| self.messages.flush())
            .map_err(|error| Self::write_error(&error))?;
        let mut answer = String::new();
        self.input
            .read_line(&mut answer)
            .map_err(|_| OperationError::Usage("the confirmation could not be read"))?;
        let answer = answer.trim();
        Ok(match request.typed {
            Some(expected) => answer == expected,
            None => answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes"),
        })
    }

    fn write_error(error: &IoError) -> OperationError {
        if error.kind() == IoErrorKind::BrokenPipe {
            OperationError::OutputClosed
        } else {
            OperationError::Output
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::ui::console::{Confirmation, Console};
    use crate::ui::terminal::Terminal;

    fn answer(input: &str, typed: Option<&str>) -> (bool, String) {
        let (mut out, mut messages) = (Vec::new(), Vec::new());
        let mut input = input.as_bytes();
        let accepted = Console::new(Terminal::piped(), &mut out, &mut messages, &mut input)
            .confirm(&Confirmation {
                title: "Terminate execution",
                details: &[("Execution", "exec-1".into()), ("Revision", "12".into())],
                typed,
            })
            .expect("answer");
        assert!(out.is_empty(), "questions must not mix with results");
        (accepted, String::from_utf8(messages).expect("text"))
    }

    #[test]
    fn a_confirmation_shows_the_scope_and_defaults_to_no() {
        // Act
        let (accepted, prompt) = answer("\n", None);

        // Assert
        assert!(!accepted);
        assert!(prompt.contains("  Execution   exec-1\n  Revision    12\n"));
        assert!(prompt.ends_with("Continue? [y/N] "));
        assert!(answer("y\n", None).0);
        assert!(!answer("", None).0);
    }

    #[test]
    fn a_severe_change_needs_the_exact_name() {
        assert!(answer("acme\n", Some("acme")).0);
        assert!(!answer("y\n", Some("acme")).0);
        assert!(!answer("ACME\n", Some("acme")).0);
    }
}
