//! Connects installed coding agents to `fyrr mcp` with their own commands.
//! fyrr only reads their settings and never repeats anything from them. No
//! client runs before the person agrees, because even `claude mcp get` rewrites
//! the settings and starts servers.
use super::{git, paths};
use rustix::fs::{Access, access};
use serde_json::{Value, json};
use std::env;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(20);

struct Client {
    name: &'static str,
    program: &'static str,
    /// Moves the settings.
    variable: &'static str,
    add: &'static str,
    scope: &'static str,
}

const CLAUDE: Client = Client {
    name: "Claude Code",
    program: "claude",
    variable: "CLAUDE_CONFIG_DIR",
    add: "mcp add --scope local fyrr -- fyrr mcp",
    scope: "this repository and its linked worktrees",
};
const CODEX: Client = Client {
    name: "Codex",
    program: "codex",
    variable: "CODEX_HOME",
    add: "mcp add fyrr -- fyrr mcp",
    scope: "ALL repositories you open with Codex, not only this one",
};

enum State {
    Connected,
    Missing,
    /// Why, and the file that says so.
    Left(&'static str, PathBuf),
}

/// The first match on PATH. None if a repository could decide what runs: a
/// relative folder depends on the session, and a worktree on its checkout.
fn on_path(name: &str, trees: &[PathBuf]) -> Option<PathBuf> {
    let outside = |path: PathBuf| !trees.iter().any(|tree| path.starts_with(tree));
    for dir in env::split_paths(&env::var_os("PATH")?) {
        if !dir.is_absolute() {
            return None;
        }
        let path = dir.join(name);
        if path.is_file() && access(&path, Access::EXEC_OK).is_ok() {
            let safe = outside(dir.canonicalize().ok()?) && outside(path.canonicalize().ok()?);
            return safe.then_some(path);
        }
    }
    None
}

/// Whether the name `fyrr` will start this program in later sessions.
fn lasting(trees: &[PathBuf]) -> Option<bool> {
    let found = on_path("fyrr", trees)?;
    // uvx and an activated environment change PATH for one shell only.
    let temporary = found.parent()?.with_file_name("pyvenv.cfg").exists();
    let found = found.canonicalize().ok()?;
    let running = env::current_exe().ok()?.canonicalize().ok()?;
    // The script of the Python wheel starts the binary in the `lib` beside it.
    let wheel = found.parent()?.with_file_name("lib").canonicalize();
    let ours = running == found || wheel.is_ok_and(|lib| running.starts_with(lib));
    Some(!temporary && ours)
}

/// None if the file cannot be read or parsed. A missing file is empty.
fn read(path: &Path) -> Option<Value> {
    if !path.try_exists().ok()? {
        return Some(Value::Null);
    }
    // A checkout can make its `.mcp.json` a link to a device, a pipe or a huge file.
    let meta = fs::metadata(path).ok()?;
    let usable = meta.is_file() && meta.len() <= 16 << 20;
    let text = usable.then(|| fs::read_to_string(path).ok())??;
    if path.ends_with("config.toml") {
        toml::from_str(&text).ok()
    } else {
        serde_json::from_str(&text).ok()
    }
}

/// The value under these keys, or null. None if something else is in their place.
fn get<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().try_fold(value, |value, key| {
        (value.is_null() || value.is_object()).then(|| &value[key])
    })
}

/// Whether the limit stopped the command. It shares our process group, so that
/// Ctrl-C stops both.
fn run(program: &Path, args: &str) -> bool {
    let started = Instant::now();
    let mut command = Command::new(program);
    command.args(args.split(' ')).stdin(Stdio::null());
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let Ok(mut child) = command.spawn() else {
        return false;
    };
    while matches!(child.try_wait(), Ok(None)) {
        if started.elapsed() > LIMIT {
            let _ = child.kill();
            let _ = child.wait();
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

impl Client {
    fn settings(&self, home: &Path) -> PathBuf {
        // Both clients treat an empty variable as unset.
        let moved = env::var_os(self.variable).filter(|dir| !dir.is_empty());
        let folder = |name| moved.clone().map_or_else(|| home.join(name), PathBuf::from);
        if self.program == "codex" {
            return folder(".codex").join("config.toml");
        }
        // Claude Code still uses this older file where it exists.
        let old = folder(".claude").join(".config.json");
        if old.exists() {
            return old;
        }
        folder("").join(".claude.json")
    }

    /// None if fyrr cannot tell. The folders start with the main worktree.
    fn state(&self, home: &Path, folders: &[PathBuf]) -> Option<State> {
        let file = self.settings(home);
        let all = read(&file)?;
        let mut entry = get(&all, &["mcp_servers", "fyrr"])?;
        let mut disabled = entry["enabled"] == false;
        if self.program == "claude" {
            // Claude Code files a repository under the first path that Git
            // lists. It takes the private entry, then an approved one in
            // `.mcp.json`, then the one of the user.
            let project = get(&all, &["projects", &folders.first()?.to_string_lossy()])?;
            let off = project["disabledMcpServers"].as_array();
            disabled = off.is_some_and(|off| off.contains(&json!("fyrr")));
            entry = get(project, &["mcpServers", "fyrr"])?;
            if entry.is_null() {
                for folder in folders {
                    let file = folder.join(".mcp.json");
                    if !get(&read(&file)?, &["mcpServers", "fyrr"])?.is_null() {
                        let why = "Claude Code asks you to approve the entry in .mcp.json";
                        return Some(State::Left(why, file));
                    }
                }
                entry = get(&all, &["mcpServers", "fyrr"])?;
            }
        }
        Some(if disabled {
            State::Left("It has fyrr disabled", file)
        } else if entry.is_null() {
            State::Missing
        } else if entry["command"] == "fyrr" && entry["args"] == json!(["mcp"]) {
            State::Connected
        } else {
            State::Left("It has another entry named fyrr", file)
        })
    }

    #[allow(clippy::print_stdout)]
    fn report(&self, state: Option<&State>) {
        let Self { name, program, .. } = self;
        match state {
            Some(State::Connected) => println!("  {name}: connected"),
            Some(State::Missing) => println!("  {name}: not connected"),
            Some(State::Left(why, file)) => {
                println!("  {name}: not connected by fyrr. {why}.");
                println!("    See {}", file.display());
            }
            None => {
                println!("  {name}: fyrr cannot tell. It cannot read the settings or .mcp.json.");
                println!("    To connect it yourself, run: {program} {}", self.add);
            }
        }
    }
}

/// List the clients and connect the missing ones after one confirmation. A
/// problem with a client never fails the setup of the repository.
#[allow(clippy::print_stdout)]
pub(super) fn connect(yes: bool, root: &Path) {
    println!("\nCoding agents");
    let home = env::home_dir().unwrap_or_default();
    let Ok(list) = git(&home, root, &["worktree", "list", "--porcelain", "-z"]) else {
        println!("  not checked. Run `fyrr init` again.");
        return;
    };
    let trees: Vec<_> = paths(&list).map(Path::to_owned).collect();
    // Claude Code also reads `.mcp.json` in each folder above the current one.
    let cwd = env::current_dir().unwrap_or_default();
    let above = cwd.ancestors().map(Path::to_owned);
    let folders: Vec<_> = trees.iter().cloned().chain(above).collect();
    let mut missing = Vec::new();
    for client in [CLAUDE, CODEX] {
        let Some(program) = on_path(client.program, &trees) else {
            println!("  {}: not found on PATH", client.name);
            continue;
        };
        let state = client.state(&home, &folders);
        client.report(state.as_ref());
        if matches!(state, Some(State::Missing)) {
            let file = client.settings(&home);
            missing.push((client, program, file));
        }
    }
    if missing.is_empty() {
        return;
    }
    if lasting(&trees) != Some(true) {
        println!(
            "\nTo connect them, install fyrr so that `fyrr` on PATH is this program in every\n\
             shell and outside this repository, for example with `uv tool install fyrr`.\n\
             Then run `fyrr init` again."
        );
        return;
    }
    println!("\nThese commands connect them:");
    for (client, _, file) in &missing {
        println!("\n  {} {}", client.program, client.add);
        println!("    Changes {}", file.display());
        println!("    Applies to {}", client.scope);
    }
    println!();
    if !yes {
        if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
            println!("Nothing was connected. To run these commands, use `fyrr init --yes`.");
            return;
        }
        print!("Run them now? [y/N] ");
        let mut answer = String::new();
        let _ = io::stdout().flush();
        // Ctrl-D leaves the cursor behind the question.
        if matches!(io::stdin().read_line(&mut answer), Ok(0)) {
            println!();
        }
        if !matches!(answer.trim(), "y" | "Y" | "yes") {
            println!("Nothing was connected.");
            return;
        }
    }
    let mut changed = false;
    for (client, program, file) in missing {
        // Codex replaces an entry that appeared while the question waited.
        let mut state = client.state(&home, &folders);
        if client.settings(&home) != file {
            println!(
                "  {}: its settings moved. Run `fyrr init` again.",
                client.name
            );
            continue;
        }
        if matches!(state, Some(State::Missing)) {
            if run(&program, client.add) {
                let limit = LIMIT.as_secs();
                println!("  {}: stopped after {limit} seconds.", client.name);
                println!("    A process that it started can still change its settings.");
            }
            // The entry decides. A client can fail after it wrote the entry.
            state = client.state(&home, &folders);
            changed |= matches!(state, Some(State::Connected));
        }
        client.report(state.as_ref());
        if matches!(state, Some(State::Missing)) {
            println!("    The command added no entry. To see why, run:");
            println!("    {} {}", client.program, client.add);
        }
    }
    if changed {
        println!("Restart open sessions to use fyrr.");
    }
}
