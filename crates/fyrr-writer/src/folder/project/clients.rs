//! Connects installed coding agents to `fyrr mcp` with their own commands.
//! fyrr only reads their settings and never repeats anything from them. No
//! client runs before the person agrees, because even `claude mcp get` rewrites
//! the settings and starts servers.
use super::{ask, git, paths};
use fyrr_core::exit;
use rustix::fs::{Access, access};
use serde_json::{Value, json};
use std::env;
use std::fs;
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
    remove: &'static str,
    scope: &'static str,
}

const CLAUDE: Client = Client {
    name: "Claude Code",
    program: "claude",
    variable: "CLAUDE_CONFIG_DIR",
    add: "mcp add --scope local fyrr -- fyrr mcp",
    remove: "mcp remove --scope local fyrr",
    scope: "this repository and its linked worktrees",
};
const CODEX: Client = Client {
    name: "Codex",
    program: "codex",
    variable: "CODEX_HOME",
    add: "mcp add fyrr -- fyrr mcp",
    remove: "mcp remove fyrr",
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

/// The worktrees that Git lists, main one first, and every folder whose
/// `.mcp.json` Claude Code reads: also each one above the current folder.
fn places(home: &Path, root: &Path) -> Option<(Vec<PathBuf>, Vec<PathBuf>)> {
    let list = git(home, root, &["worktree", "list", "--porcelain", "-z"]).ok()?;
    let trees: Vec<_> = paths(&list).map(Path::to_owned).collect();
    let cwd = env::current_dir().unwrap_or_default();
    let above = cwd.ancestors().map(Path::to_owned);
    let folders = trees.iter().cloned().chain(above).collect();
    Some((trees, folders))
}

fn ours(entry: &Value) -> bool {
    entry["command"] == "fyrr" && entry["args"] == json!(["mcp"])
}

impl Client {
    /// The entry that `add` writes and `remove` deletes, or null.
    fn own<'a>(&self, all: &'a Value, folders: &[PathBuf]) -> Option<&'a Value> {
        if self.program == "codex" {
            return get(all, &["mcp_servers", "fyrr"]);
        }
        // Claude Code files a repository under the first path that Git lists.
        let main = folders.first()?.to_string_lossy();
        get(all, &["projects", &main, "mcpServers", "fyrr"])
    }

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
        let mut entry = self.own(&all, folders)?;
        let mut disabled = entry["enabled"] == false;
        if self.program == "claude" {
            // It takes the private entry, then an approved one in `.mcp.json`,
            // then the one of the user.
            let project = get(&all, &["projects", &folders.first()?.to_string_lossy()])?;
            let off = project["disabledMcpServers"].as_array();
            disabled = off.is_some_and(|off| off.contains(&json!("fyrr")));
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
        } else if ours(entry) {
            State::Connected
        } else {
            State::Left("It has another entry named fyrr", file)
        })
    }

    /// Run a command of the client for a limited time. It shares our process
    /// group, so that Ctrl-C stops both.
    #[allow(clippy::print_stdout)]
    fn run(&self, program: &Path, args: &str) {
        let started = Instant::now();
        let mut command = Command::new(program);
        command.args(args.split(' ')).stdin(Stdio::null());
        command.stdout(Stdio::null()).stderr(Stdio::null());
        let Ok(mut child) = command.spawn() else {
            return;
        };
        while matches!(child.try_wait(), Ok(None)) {
            if started.elapsed() > LIMIT {
                let _ = child.kill();
                let _ = child.wait();
                let limit = LIMIT.as_secs();
                println!("  {}: stopped after {limit} seconds.", self.name);
                println!("    A process that it started can still change its settings.");
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[allow(clippy::print_stdout)]
    fn report(&self, state: Option<&State>, args: &str) {
        let Self { name, program, .. } = self;
        match state {
            Some(State::Connected) => println!("  {name}: connected"),
            Some(State::Missing) => println!("  {name}: not connected"),
            Some(State::Left(why, file)) => {
                println!("  {name}: not connected by fyrr. {why}.");
                println!("    See {}", file.display());
            }
            None => {
                let shared = if *program == "claude" {
                    " or a .mcp.json"
                } else {
                    ""
                };
                println!("  {name}: fyrr cannot tell. It cannot read its settings{shared}.");
                println!("    To do it yourself, run: {program} {args}");
            }
        }
    }

    /// Remove the entry that `add` wrote, after its own question. Any other entry
    /// stays and is named.
    #[allow(clippy::print_stdout)]
    fn disconnect(&self, yes: bool, home: &Path, trees: &[PathBuf], folders: &[PathBuf]) -> u8 {
        let Self { name, program, .. } = self;
        let file = self.settings(home);
        let connected = || {
            let all = read(&self.settings(home))?;
            self.own(&all, folders).map(ours)
        };
        if connected() == Some(true) {
            let Some(path) = on_path(program, trees) else {
                println!("  {name}: not found on PATH, but its entry fyrr is still there.");
                println!("    Delete the entry in {}", file.display());
                return exit::FAILURE;
            };
            self.report(self.state(home, folders).as_ref(), self.remove);
            println!("    This command removes its entry.\n");
            println!("  {program} {}", self.remove);
            println!("    Changes {}", file.display());
            println!("    Applies to {}\n", self.scope);
            match ask(&format!("Disconnect {name}?"), yes) {
                Some(true) => {}
                Some(false) => {
                    println!("  {name}: its entry stays.");
                    return 0;
                }
                None => {
                    println!("  {name}: its entry stays. To run this command, add `--yes`.");
                    return exit::USAGE;
                }
            }
            if self.settings(home) != file || connected() != Some(true) {
                println!("  {name}: its settings changed. Run `fyrr init --remove` again.");
                return exit::FAILURE;
            }
            self.run(&path, self.remove);
            if connected() == Some(true) {
                println!("  {name}: still connected. To see why, run:");
                println!("    {program} {}", self.remove);
                return exit::FAILURE;
            }
        }
        match self.state(home, folders) {
            Some(State::Connected) => {
                println!("  {name}: your own entry for all repositories stays.");
                println!("    See {}", file.display());
            }
            state => {
                self.report(state.as_ref(), self.remove);
                if state.is_none() {
                    return exit::FAILURE;
                }
            }
        }
        0
    }
}

/// Returns the exit code.
#[allow(clippy::print_stdout)]
pub(super) fn disconnect(yes: bool, home: &Path, root: &Path) -> u8 {
    println!("Coding agents");
    let Some((trees, folders)) = places(home, root) else {
        println!("  not checked. Run `fyrr init --remove` again.");
        return exit::FAILURE;
    };
    let codes = [CLAUDE, CODEX].map(|client| client.disconnect(yes, home, &trees, &folders));
    codes.into_iter().max().unwrap_or_default()
}

/// List the clients and connect the missing ones after one confirmation. A
/// problem with a client never fails the setup of the repository.
#[allow(clippy::print_stdout)]
pub(super) fn connect(yes: bool, root: &Path) {
    println!("\nCoding agents");
    let home = env::home_dir().unwrap_or_default();
    let Some((trees, folders)) = places(&home, root) else {
        println!("  not checked. Run `fyrr init` again.");
        return;
    };
    let mut missing = Vec::new();
    for client in [CLAUDE, CODEX] {
        let Some(program) = on_path(client.program, &trees) else {
            println!("  {}: not found on PATH", client.name);
            continue;
        };
        let state = client.state(&home, &folders);
        client.report(state.as_ref(), client.add);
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
    match ask("Run them now?", yes) {
        Some(true) => {}
        Some(false) => {
            println!("Nothing was connected.");
            return;
        }
        None => {
            println!("Nothing was connected. To run these commands, use `fyrr init --yes`.");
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
            client.run(&program, client.add);
            // The entry decides. A client can fail after it wrote the entry.
            state = client.state(&home, &folders);
            changed |= matches!(state, Some(State::Connected));
        }
        client.report(state.as_ref(), client.add);
        if matches!(state, Some(State::Missing)) {
            println!("    The command added no entry. To see why, run:");
            println!("    {} {}", client.program, client.add);
        }
    }
    if changed {
        println!("Restart open sessions to use fyrr.");
    }
}
