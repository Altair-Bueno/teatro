//! The prompt of the examples: it reads commands, one line each, and prints
//! what happens meanwhile above the line being typed.
//!
//! Commands can be piped in too. They are then echoed after `>`, so that the
//! output reads like a session.

use core::ops::ControlFlow;
use core::pin::pin;
use std::io;
use std::io::IsTerminal as _;
use std::io::Write as _;
use std::thread;

use rustyline::DefaultEditor;
use rustyline::ExternalPrinter;
use rustyline::error::ReadlineError;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;

/// A line read, or why it could not be, and where to tell that its answer was
/// printed.
type Typed = (io::Result<String>, oneshot::Sender<()>);

/// Where the prompt prints: above the line being typed on a terminal.
struct Screen(Option<Box<dyn ExternalPrinter + Send>>);

impl Screen {
    fn print(&mut self, text: &str) -> io::Result<()> {
        match &mut self.0 {
            Some(printer) => printer.print(format!("{text}\n")).map_err(io::Error::other),
            None => writeln!(io::stdout(), "{text}"),
        }
    }

    /// Print the events that already arrived.
    fn print_arrived(&mut self, events: &mut UnboundedReceiver<String>) -> io::Result<()> {
        while let Ok(event) = events.try_recv() {
            self.print(&event)?;
        }
        Ok(())
    }
}

/// Send the lines `next` gives until it has no more, waiting for each to be
/// answered before asking for the next. Blank lines are skipped.
fn forward(mut next: impl FnMut() -> Option<io::Result<String>>, lines: &UnboundedSender<Typed>) {
    while let Some(line) = next() {
        if line.as_ref().is_ok_and(|line| line.trim().is_empty()) {
            continue;
        }
        let (answered, answer) = oneshot::channel();
        if lines.send((line, answered)).is_err() || answer.blocking_recv().is_err() {
            return;
        }
    }
}

/// The next line typed at `prompt`, kept in the history. Ctrl-C drops the line
/// being typed.
fn typed_line(editor: &mut DefaultEditor, prompt: &str) -> Option<String> {
    loop {
        match editor.readline(prompt) {
            Ok(line) => {
                if !line.trim().is_empty() {
                    let _without_history = editor.add_history_entry(&line);
                }
                return Some(line);
            }
            Err(ReadlineError::Interrupted) => {}
            Err(_input_ended) => return None,
        }
    }
}

/// Start reading lines on a thread of their own: typed at `prompt` when the
/// standard input is a terminal, and as they come otherwise.
fn read(prompt: String) -> io::Result<(Screen, UnboundedReceiver<Typed>)> {
    let (lines, typed) = mpsc::unbounded_channel();
    let thread = thread::Builder::new().name("prompt".into());
    let screen = if io::stdin().is_terminal() {
        let mut editor = DefaultEditor::new().map_err(io::Error::other)?;
        // There is none when the standard output is no terminal.
        let printer = editor
            .create_external_printer()
            .ok()
            .map(|printer| -> Box<dyn ExternalPrinter + Send> { Box::new(printer) });
        let _detached =
            thread.spawn(move || forward(|| typed_line(&mut editor, &prompt).map(Ok), &lines))?;
        Screen(printer)
    } else {
        // Not through rustyline, which would print the prompt before each
        // line on a terminal it does not support, such as `TERM=dumb`.
        let _detached = thread.spawn(move || {
            let mut piped = io::stdin().lines();
            forward(|| piped.next(), &lines);
        })?;
        Screen(None)
    };
    Ok((screen, typed))
}

/// Print `greeting`, then have `answer` do each line of the standard input
/// until it breaks off with a value, or the input ends, which gives `None`.
///
/// What `answer` continues with is printed, unless it is empty, and the next
/// line is read only after that. The `events` are printed as they arrive, also
/// while `answer` runs. Those that arrive after this returned stay in the
/// channel.
///
/// # Errors
///
/// When the terminal, the standard input or the standard output fails.
pub async fn run<T>(
    prompt: String,
    greeting: &str,
    events: &mut UnboundedReceiver<String>,
    mut answer: impl AsyncFnMut(&str) -> ControlFlow<T, String>,
) -> io::Result<Option<T>> {
    // A terminal shows what is typed by itself.
    let echo = !io::stdin().is_terminal();
    // Before the reader starts, so that the first prompt comes after it.
    writeln!(io::stdout(), "{greeting}")?;
    let (mut screen, mut typed) = read(prompt)?;
    loop {
        // Events first: what has happened is shown before the next line.
        let next = loop {
            tokio::select! {
                biased;
                Some(event) = events.recv() => screen.print(&event)?,
                next = typed.recv() => break next,
            }
        };
        let Some((line, answered)) = next else {
            screen.print_arrived(events)?;
            return Ok(None);
        };
        let line = line?;
        if echo {
            screen.print(&format!("> {line}"))?;
        }
        let flow = {
            let mut answering = pin!(answer(&line));
            loop {
                tokio::select! {
                    biased;
                    Some(event) = events.recv() => screen.print(&event)?,
                    flow = &mut answering => break flow,
                }
            }
        };
        if let ControlFlow::Continue(text) = &flow
            && !text.is_empty()
        {
            screen.print(text)?;
        }
        screen.print_arrived(events)?;
        if let ControlFlow::Break(end) = flow {
            return Ok(Some(end));
        }
        let _reader_gone = answered.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_error_is_handed_over_and_ends_the_reading() {
        let (lines, mut typed) = mpsc::unbounded_channel();
        let reader = thread::spawn(move || {
            let mut input = [
                Ok(String::from("first")),
                Ok(String::from("  ")),
                Err(io::Error::from(io::ErrorKind::InvalidData)),
                Ok(String::from("after")),
            ]
            .into_iter();
            forward(|| input.next(), &lines);
        });
        let mut got = Vec::new();
        while let Some((line, answered)) = typed.blocking_recv() {
            match line {
                Ok(line) => {
                    got.push(Ok(line));
                    let _reader_gone = answered.send(());
                }
                Err(error) => got.push(Err(error.kind())),
            }
        }
        assert_eq!(
            got,
            [Ok(String::from("first")), Err(io::ErrorKind::InvalidData)]
        );
        assert!(reader.join().is_ok());
    }
}
