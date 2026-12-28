use std::env::var_os as EnvVarOs;
use std::io::{IsTerminal, stderr as IoStderr, stdin as IoStdin, stdout as IoStdout};

use terminal_size::{Height, Width, terminal_size};

const DEFAULT_WIDTH: usize = 80;
const DEFAULT_HEIGHT: usize = 24;

/// The presentation switches that the user passed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DisplayFlags {
    pub no_color: bool,
    pub ascii: bool,
    pub plain: bool,
    pub quiet: bool,
}

/// What the attached streams support, after applying the user's switches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Terminal {
    /// Results go to a person instead of a pipe or file.
    pub decorated: bool,
    /// Result text can use ANSI colors.
    pub color: bool,
    /// Messages on standard error can use ANSI colors.
    pub message_color: bool,
    /// Status symbols are ASCII.
    pub ascii: bool,
    /// Lines already printed can be replaced.
    pub redraw: bool,
    /// The user can answer a question.
    pub interactive: bool,
    /// Notices and next steps are hidden.
    pub quiet: bool,
    pub width: usize,
    pub height: usize,
}

impl Terminal {
    /// Output for a pipe, a file or a test: no decoration, color, redraw or questions.
    pub const fn piped() -> Self {
        Self {
            decorated: false,
            color: false,
            message_color: false,
            ascii: false,
            redraw: false,
            interactive: false,
            quiet: false,
            width: DEFAULT_WIDTH,
            height: DEFAULT_HEIGHT,
        }
    }

    pub fn detect(flags: DisplayFlags) -> Self {
        let streams = Streams {
            input: IoStdin().is_terminal(),
            output: IoStdout().is_terminal(),
            messages: IoStderr().is_terminal(),
            no_color: EnvVarOs("NO_COLOR").is_some_and(|value| !value.is_empty()),
            dumb: EnvVarOs("TERM").is_some_and(|value| value == "dumb"),
            size: terminal_size()
                .map(|(Width(width), Height(height))| (usize::from(width), usize::from(height))),
        };
        Self::from_streams(flags, &streams)
    }

    fn from_streams(flags: DisplayFlags, streams: &Streams) -> Self {
        let (width, height) = streams.size.unwrap_or((DEFAULT_WIDTH, DEFAULT_HEIGHT));
        let color = !flags.no_color && !streams.no_color && !streams.dumb;
        Self {
            decorated: streams.output,
            color: streams.output && color,
            message_color: streams.messages && color,
            ascii: flags.ascii,
            redraw: streams.output && !flags.plain && !streams.dumb,
            interactive: streams.input && streams.messages,
            quiet: flags.quiet,
            width,
            height,
        }
        .with_plain(flags.plain)
    }

    /// Plain output keeps aligned text and color but drops symbols and redraws.
    const fn with_plain(mut self, plain: bool) -> Self {
        if plain {
            self.decorated = false;
        }
        self
    }
}

struct Streams {
    input: bool,
    output: bool,
    messages: bool,
    no_color: bool,
    dumb: bool,
    size: Option<(usize, usize)>,
}

#[cfg(test)]
mod tests {
    use crate::ui::terminal::{DisplayFlags, Streams, Terminal};

    fn attached() -> Streams {
        Streams {
            input: true,
            output: true,
            messages: true,
            no_color: false,
            dumb: false,
            size: Some((120, 40)),
        }
    }

    #[test]
    fn a_pipe_never_gets_decoration_color_or_redraw() {
        // Arrange
        let streams = Streams {
            output: false,
            ..attached()
        };

        // Act
        let terminal = Terminal::from_streams(DisplayFlags::default(), &streams);

        // Assert
        assert!(!terminal.decorated && !terminal.color && !terminal.redraw);
    }

    #[test]
    fn a_question_needs_both_an_input_and_a_message_terminal() {
        // Arrange
        let streams = Streams {
            input: false,
            ..attached()
        };

        // Act
        let scripted = Terminal::from_streams(DisplayFlags::default(), &streams);
        let person = Terminal::from_streams(DisplayFlags::default(), &attached());

        // Assert
        assert!(!scripted.interactive && person.interactive);
    }

    #[test]
    fn no_color_and_plain_disable_only_their_own_features() {
        // Arrange
        let no_color = DisplayFlags {
            no_color: true,
            ..DisplayFlags::default()
        };
        let plain = DisplayFlags {
            plain: true,
            ..DisplayFlags::default()
        };

        // Act
        let no_color = Terminal::from_streams(no_color, &attached());
        let plain = Terminal::from_streams(plain, &attached());

        // Assert
        assert!(!no_color.color && no_color.redraw && no_color.decorated);
        assert!(!plain.redraw && !plain.decorated && plain.interactive);
        assert_eq!(plain.width, 120);
    }
}
