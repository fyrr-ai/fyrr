//! `fyrr search` without a query: search as you type on a terminal.
use super::*;
use crate::cli::{line, title};
use fyrr_core::mcp::{OutputMode, SearchOutput};
use rustix::termios::{OptionalActions, Termios, tcgetattr, tcgetwinsize, tcsetattr};
use std::io::{IsTerminal, Read, Write, stderr, stdin, stdout};
use std::os::fd::{AsFd, OwnedFd};

/// Lines above the hits: the query, the time and an empty one below each.
const HEADER: usize = 4;

/// The terminal's second screen in raw mode, until dropped.
struct Screen {
    cooked: Termios,
    stderr: OwnedFd,
}

impl Screen {
    fn open() -> std::io::Result<Self> {
        let cooked = tcgetattr(stdin())?;
        let screen = Self {
            stderr: stderr().as_fd().try_clone_to_owned()?,
            cooked,
        };
        // Operator events would write over the hits.
        if stderr().is_terminal() {
            let null = std::fs::OpenOptions::new().write(true).open("/dev/null")?;
            rustix::stdio::dup2_stderr(null)?;
        }
        let mut raw = screen.cooked.clone();
        raw.make_raw();
        tcsetattr(stdin(), OptionalActions::Now, &raw)?;
        // Without wrapping, the terminal itself cuts a line that is too long.
        stdout().write_all(b"\x1b[?1049h\x1b[?7l")?;
        Ok(screen)
    }

    /// Rows and columns.
    fn size() -> (usize, usize) {
        tcgetwinsize(stdout())
            .ok()
            .filter(|size| size.ws_row > 0 && size.ws_col > 0)
            .map_or((24, 80), |size| (size.ws_row.into(), size.ws_col.into()))
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let mut out = stdout();
        let _ = out.write_all(b"\x1b[?7h\x1b[?1049l");
        let _ = out.flush();
        let _ = tcsetattr(stdin(), OptionalActions::Now, &self.cooked);
        let _ = rustix::stdio::dup2_stderr(&self.stderr);
    }
}

/// The start of `text` in one line. The terminal cuts what wide characters add.
fn cut(text: &str, columns: usize) -> String {
    let words = text.split_whitespace().flat_map(|word| [word, " "]);
    let text: String = words.flat_map(str::chars).take(columns).collect();
    line(text.trim_end())
}

/// One whole picture of the screen, so that nothing has to be cleared first.
fn frame(
    query: &str,
    found: Option<&(Result<SearchOutput>, Duration)>,
    (rows, columns): (usize, usize),
) -> String {
    // The end of a long query stays in sight, beside the badge and the cursor.
    let hidden = (query.chars().count() + 8).saturating_sub(columns);
    let shown: String = line(query).chars().skip(hidden).collect();
    let mut lines = vec![format!("\x1b[30;43m fyrr \x1b[0m {shown}\x1b7")];
    lines.push(String::new());
    match found {
        None => {
            lines.push("\x1b[2mType to search. Enter prints the list, Esc leaves.\x1b[0m".into());
        }
        Some((Err(error), _)) => lines.push(format!("error: {error}")),
        Some((Ok(output), took)) => {
            let none = if output.hits.is_empty() {
                "  No matching documents."
            } else {
                ""
            };
            lines.push(format!(
                "\x1b[2mfound in {:.0} ms\x1b[0m{none}  {}",
                took.as_secs_f64() * 1000.0,
                compact::format_search_notices(output).trim_start()
            ));
            lines.push(String::new());
            for hit in &output.hits {
                let title = cut(title(hit), columns);
                let left = columns.saturating_sub(title.chars().count() + 2);
                let source = cut(&hit.source_id, left);
                lines.push(format!("\x1b[1;36m{title}\x1b[0m  \x1b[2m{source}\x1b[0m"));
                let text = hit.content.as_deref();
                let text = text.or(hit.excerpt.as_ref().map(|excerpt| excerpt.text.as_str()));
                let text = cut(text.unwrap_or_default(), columns.saturating_sub(2));
                lines.push(format!("  {text}"));
            }
        }
    }
    lines.truncate(rows);
    format!("\x1b[H{}\x1b[J\x1b8", lines.join("\x1b[K\r\n"))
}

#[derive(Debug, PartialEq, Eq)]
enum End {
    /// Leave the hits in the terminal.
    Print,
    Leave,
}

/// Applies what was typed to the query.
fn edit(query: &mut String, typed: &str) -> Option<End> {
    let mut keys = typed.chars();
    while let Some(key) = keys.next() {
        match key {
            // An arrow key sends more in the same read, the Esc key does not.
            '\x1b' => match keys.next() {
                None | Some('\x1b') => return Some(End::Leave),
                Some('[' | 'O') => drop(keys.find(|c| ('@'..='~').contains(c))),
                Some(_) => {}
            },
            '\r' | '\n' => return Some(End::Print),
            // Ctrl-C and Ctrl-D.
            '\x03' | '\x04' => return Some(End::Leave),
            '\x08' | '\x7f' => drop(query.pop()),
            // Ctrl-U and Ctrl-W.
            '\x15' => query.clear(),
            '\x17' => {
                let word = |c: char| !c.is_whitespace();
                query.truncate(query.trim_end().trim_end_matches(word).len());
            }
            key if key.is_control() => {}
            key => query.push(key),
        }
    }
    None
}

/// What arrives on stdin, in whole characters.
fn typed() -> mpsc::Receiver<String> {
    let (sender, keys) = mpsc::channel(16);
    std::thread::spawn(move || {
        let (mut bytes, mut chunk) = (Vec::new(), [0; 1024]);
        while let Ok(read @ 1..) = stdin().read(&mut chunk) {
            bytes.extend_from_slice(&chunk[..read]);
            let whole = match str::from_utf8(&bytes) {
                Err(error) if error.error_len().is_none() => error.valid_up_to(),
                _ => bytes.len(),
            };
            let rest = bytes.split_off(whole);
            let text = String::from_utf8_lossy(&bytes).into_owned();
            bytes = rest;
            if !text.is_empty() && sender.blocking_send(text).is_err() {
                return;
            }
        }
    });
    keys
}

/// Searches for the query each time it changes, one search at a time, until
/// Enter, which returns the hits, or Esc.
pub(crate) async fn search_as_you_type(
    reader: PreparedReader,
    limit: usize,
    output: OutputMode,
) -> Result<Option<SearchOutput>> {
    // It sleeps: a forgotten terminal makes no storage requests.
    let service = start_guarded(reader, (), true, false, None).await?;
    let screen = Screen::open().map_err(|_| TransportUnavailable)?;
    let mut keys = typed();
    let (mut query, mut asked) = (String::new(), String::new());
    let (mut found, mut printing) = (None, false);
    let mut running = FuturesUnordered::new();
    loop {
        let size = Screen::size();
        if running.is_empty() && query.trim() != asked {
            query.trim().clone_into(&mut asked);
            if asked.is_empty() {
                found = None;
            } else {
                let fitting = (size.0.saturating_sub(HEADER) / 2).max(1).min(limit);
                let arguments = json!({"query": asked, "limit": fitting, "output": output});
                running.push(async {
                    let started = Instant::now();
                    (service.search(arguments).await, started.elapsed())
                });
            }
        }
        let mut out = stdout();
        out.write_all(frame(&query, found.as_ref(), size).as_bytes())
            .and_then(|()| out.flush())
            .map_err(|_| TransportUnavailable)?;
        if printing && running.is_empty() {
            drop(screen);
            return found.map(|(answer, _)| answer).transpose();
        }
        tokio::select! {
            typed = keys.recv() => {
                // After Enter the query stands, but one can still leave.
                let mut late = String::new();
                let query = if printing { &mut late } else { &mut query };
                match typed.map_or(Some(End::Leave), |typed| edit(query, &typed)) {
                    Some(End::Leave) => return Ok(None),
                    Some(End::Print) => printing = true,
                    None => {}
                }
            }
            Some(answer) = running.next() => found = Some(answer),
        }
    }
}

impl McpService {
    /// One search as `identity.stdio_user`, on the path of an MCP call over stdio.
    async fn search(&self, arguments: Value) -> Result<SearchOutput> {
        let call = serde_json::from_value(arguments)
            .ok()
            .and_then(|args| ToolCall::Search(Box::new(args)).validated().ok())
            .ok_or(InvalidArgument)?;
        let claims = Arc::new(ResponseClaims::default());
        claims.admit(&self.slots)?;
        let timing = call.timing(Instant::now(), CancellationToken::new());
        let answer = self
            .run(
                call,
                RequestAccess::Stdio,
                timing,
                claims,
                false,
                Reply::Json,
            )
            .await?;
        serde_json::from_slice(&answer).map_err(|_| StorageUnavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_edit_the_query() {
        for (before, typed, after, end) in [
            ("", "žluťoučký kůň", "žluťoučký kůň", None),
            ("kůň", "\x7f", "ků", None),
            ("", "\x7f", "", None),
            ("žluťoučký kůň ", "\x17", "žluťoučký ", None),
            ("kůň", "\x17", "", None),
            ("one two", "\x15", "", None),
            ("one", "\t\0", "one", None),
            ("one", "\x1b[A", "one", None),
            ("one", " t\x1b[1;5Cw\x1bOAo", "one two", None),
            ("one", " two\rthree", "one two", Some(End::Print)),
            ("one", "\x1b", "one", Some(End::Leave)),
            ("one", "\x03", "one", Some(End::Leave)),
        ] {
            let mut query = before.to_owned();
            assert_eq!(edit(&mut query, typed), end, "{before:?} {typed:?}");
            assert_eq!(query, after, "{before:?} {typed:?}");
        }
    }

    #[test]
    fn a_frame_fits_the_screen_and_holds_no_control_of_a_document() {
        let mut output: SearchOutput = serde_json::from_str(include_str!(
            "../../../../fixtures/mcp/examples/search-output.json"
        ))
        .unwrap();
        let hit = &mut output.hits[0];
        hit.title = Some("Zálohy\x1b[2J".into());
        hit.excerpt.as_mut().unwrap().text = format!("a\r\n\x1b]0;x\x07{}", "界".repeat(500));
        output.hits = vec![output.hits[0].clone(); 9];
        let found = (Ok(output), Duration::from_micros(14_400));
        let frame = frame("zá\x07loha", Some(&found), (10, 40));
        assert_eq!(frame.matches("\r\n").count(), 9);
        assert!(frame.contains("\x1b[2mfound in 14 ms\x1b[0m"), "{frame:?}");
        assert!(
            frame.contains(" zá loha\x1b7") && frame.contains("Zálohy [2J"),
            "{frame:?}"
        );
        assert!(
            !frame.replace("\r\n", "").contains(['\x07', '\r', '\n']),
            "{frame:?}"
        );
        assert!(
            !frame.contains("\x1b]") && !frame.contains("\x1b[2J"),
            "{frame:?}"
        );
        assert!(frame.matches('界').count() < 3 * 40, "{frame:?}");
        let long = super::frame(&"kůň ".repeat(20), None, (10, 20));
        assert!(long.contains("\x1b[0m kůň kůň kůň \x1b7"), "{long:?}");
    }
}
