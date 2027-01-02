//! Connects installed coding agents to `fyrr mcp` with their own commands.
//! fyrr only reads their settings and never repeats anything from them. No
//! client runs before the person agrees, because even `claude mcp get` rewrites
//! the settings and starts servers.
use super::server::{self, Server};
use super::{ask, git, paths};
use fyrr_core::exit;
use rustix::fs::{Access, access};
use serde_json::{Value, json};
use std::env;
use std::fs;
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(20);
/// A company sign-in can include a second factor or a new password.
const SIGN_IN_LIMIT: Duration = Duration::from_secs(600);
/// The entry of the team server. The one of `fyrr mcp` has the name `fyrr`.
const TEAM: &str = "fyrr-team";
/// The docs of earlier versions gave this name to a notes folder or a server.
const TAKEN: &str = "It has another entry named fyrr";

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
    /// The entry is there, but nobody signed in.
    Open,
    /// An earlier setup added another address or client ID.
    Old,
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
fn places(home: &Path, root: Option<&Path>) -> Option<(Vec<PathBuf>, Vec<PathBuf>)> {
    let cwd = env::current_dir().unwrap_or_default();
    let Some(root) = root else {
        // Nor may a repository that fyrr cannot use decide what runs.
        let trees = cwd.ancestors().filter(|dir| dir.join(".git").exists());
        let trees = trees.filter(|dir| !home.starts_with(dir));
        return Some((trees.map(Path::to_owned).collect(), Vec::new()));
    };
    let list = git(home, root, &["worktree", "list", "--porcelain", "-z"]).ok()?;
    let trees: Vec<_> = paths(&list).map(Path::to_owned).collect();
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

    /// The entry with this name for every folder, or null. Together with the
    /// three commands below, this decides where the team server applies.
    fn everywhere<'a>(&self, all: &'a Value, name: &str) -> Option<&'a Value> {
        let codex = self.program == "codex";
        get(
            all,
            &[if codex { "mcp_servers" } else { "mcpServers" }, name],
        )
    }

    fn team_add(&self, Server { url, client_id }: &Server) -> String {
        if self.program == "codex" {
            format!("mcp add {TEAM} --url {url} --oauth-client-id={client_id}")
        } else {
            format!("mcp add --scope user --transport http --client-id {client_id} {TEAM} {url}")
        }
    }

    fn team_remove(&self) -> Vec<String> {
        let scope = if self.program == "codex" {
            ""
        } else {
            "--scope user "
        };
        vec![
            format!("mcp logout {TEAM}"),
            format!("mcp remove {scope}{TEAM}"),
        ]
    }

    /// The state of one entry, and the commands that complete it. Without a
    /// server it is the entry of `fyrr mcp`.
    fn look(
        &self,
        home: &Path,
        folders: &[PathBuf],
        server: Option<&Server>,
    ) -> (Option<State>, Vec<String>) {
        let Some(server) = server else {
            let state = self.state(home, folders);
            let missing = matches!(state, Some(State::Missing));
            return (
                state,
                missing.then(|| self.add.to_owned()).into_iter().collect(),
            );
        };
        let file = self.settings(home);
        let all = read(&file);
        let entry = all.as_ref().and_then(|all| self.everywhere(all, TEAM));
        let Some(entry) = entry else {
            return (None, Vec::new());
        };
        let added = server::added(home, &file);
        let id = if self.program == "codex" {
            "/oauth/client_id"
        } else {
            "/oauth/clientId"
        };
        let same = entry["url"] == server.url;
        let add = [self.team_add(server), format!("mcp login {TEAM}")];
        if entry.is_null() {
            (Some(State::Missing), add.into())
        } else if entry["enabled"] == false {
            let why = "It has fyrr-team disabled";
            (Some(State::Left(why, file)), Vec::new())
        } else if added["url"].is_string() && added["url"] == entry["url"] {
            if !same || entry.pointer(id) != Some(&json!(server.client_id)) {
                let all = self.team_remove().into_iter().chain(add);
                return (Some(State::Old), all.collect());
            }
            let [_, sign_in] = add;
            if added["signed_in"] != true {
                return (Some(State::Open), vec![sign_in]);
            }
            (Some(State::Connected), Vec::new())
        } else if same {
            (Some(State::Connected), Vec::new())
        } else {
            let why = "It has another entry named fyrr-team";
            (Some(State::Left(why, file)), Vec::new())
        }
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
            State::Left(TAKEN, file)
        })
    }

    /// Run a command of the client for a limited time, and say whether it
    /// succeeded. It shares our process group, so that Ctrl-C stops both. Only a
    /// sign-in gets the terminal.
    #[allow(clippy::print_stdout)]
    fn run(&self, program: &Path, args: &str) -> bool {
        let started = Instant::now();
        let mut command = Command::new(program);
        command.args(args.split(' '));
        let mut limit = SIGN_IN_LIMIT;
        if !args.starts_with("mcp login") {
            limit = LIMIT;
            command.stdin(Stdio::null());
            command.stdout(Stdio::null()).stderr(Stdio::null());
        }
        if self.program == "codex" && args.starts_with("mcp add") {
            // Codex signs in while it adds a server that answers. Without a
            // network it only adds the entry, so an interrupted sign-in can be
            // repeated on its own.
            for name in ["http_proxy", "https_proxy", "all_proxy"] {
                command.env(name, "http://127.0.0.1:9");
                command.env(name.to_uppercase(), "http://127.0.0.1:9");
            }
            command.env_remove("no_proxy").env_remove("NO_PROXY");
        }
        let Ok(mut child) = command.spawn() else {
            return false;
        };
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return status.success(),
                Ok(None) if started.elapsed() <= limit => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                _ => break,
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        let limit = limit.as_secs();
        println!("  {}: stopped after {limit} seconds.", self.name);
        println!("    A process that it started can still change its settings.");
        false
    }

    /// Run the commands for the entry of the team server.
    #[allow(clippy::print_stdout)]
    fn run_team(
        &self,
        program: &Path,
        commands: &[String],
        home: &Path,
        server: Option<&Server>,
    ) -> io::Result<()> {
        let file = self.settings(home);
        let entry = || Some(self.everywhere(&read(&file)?, TEAM)?.clone());
        for args in commands {
            if args.starts_with("mcp logout") {
                self.sign_out(program, args);
            } else if args.starts_with("mcp remove") {
                self.run(program, args);
                // Codex would replace an entry that is still there.
                if entry() != Some(Value::Null) {
                    break;
                }
                server::record(home, &file, Value::Null)?;
            } else if let Some(Server { url: new, .. }) = server {
                let signing_in = args.starts_with("mcp login");
                if !signing_in {
                    // Note it first. An entry without a note is not fyrr's.
                    server::record(home, &file, json!({"url": new}))?;
                } else if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
                    println!("  {}: to sign in, run: {} {args}", self.name, self.program);
                    break;
                } else {
                    println!(
                        "\n{}: sign in with your company account in the browser.",
                        self.name
                    );
                }
                let done = self.run(program, args);
                if entry().is_none_or(|entry| entry["url"] != *new) {
                    break;
                }
                if signing_in && done {
                    server::record(home, &file, json!({"url": new, "signed_in": true}))?;
                } else if signing_in {
                    println!("  {}: to sign in, run the same line again,", self.name);
                    println!("    or: {} {args}", self.program);
                }
            }
        }
        Ok(())
    }

    /// Let the client delete its tokens. fyrr never opens the file with them.
    #[allow(clippy::print_stdout)]
    fn sign_out(&self, program: &Path, args: &str) {
        if self.run(program, args) || self.program != "codex" {
            return;
        }
        // Codex gives up without a system keyring, also if it uses a file.
        let file = format!("-c mcp_oauth_credentials_store=file {args}");
        if self.run(program, &file) {
            println!(
                "  Codex: cannot open the system keyring. A sign-in that it saved there stays."
            );
        } else {
            println!("  Codex: did not delete its sign-in, so it stays.");
            let file = self
                .settings(Path::new("~"))
                .with_file_name(".credentials.json");
            println!("    If you use a file, it is in {}.", file.display());
        }
        println!(
            "    Look for `{TEAM}` under `Codex MCP Credentials` in the keyring, and delete it."
        );
    }

    #[allow(clippy::print_stdout)]
    fn report(&self, state: Option<&State>, args: &str) {
        let Self { name, program, .. } = self;
        match state {
            Some(State::Connected) => println!("  {name}: connected"),
            Some(State::Missing) => println!("  {name}: not connected"),
            Some(State::Open) => println!("  {name}: added, but not signed in"),
            Some(State::Old) => {
                println!("  {name}: connected with an earlier address or client ID");
            }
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

    /// Remove the entry of the team server at this address, after its own
    /// question. One that fyrr did not add stays.
    #[allow(clippy::print_stdout)]
    fn leave(&self, yes: bool, home: &Path, trees: &[PathBuf], url: &str) -> u8 {
        let Self { name, program, .. } = self;
        let file = self.settings(home);
        let entry = || Some(self.everywhere(&read(&file)?, TEAM)?.clone());
        let Some(now) = entry() else {
            println!("  {name}: fyrr cannot read {}.", file.display());
            return exit::FAILURE;
        };
        let added = server::added(home, &file);
        if now.is_null() {
            println!("  {name}: not connected to the team server");
            let _ = server::record(home, &file, Value::Null);
            return 0;
        }
        if !added["url"].is_string() || added["url"] != now["url"] {
            println!("  {name}: fyrr did not add its entry {TEAM}, so it stays.");
            println!("    See {}", file.display());
            return 0;
        }
        if now["url"] != url {
            println!("  {name}: connected to another address. To disconnect it, run:");
            println!(
                "    fyrr init --remove --server {}",
                added["url"].as_str().unwrap_or_default()
            );
            return exit::FAILURE;
        }
        let Some(path) = on_path(program, trees) else {
            println!("  {name}: not found on PATH, but its entry {TEAM} is still there.");
            println!("    Delete the entry in {}", file.display());
            return exit::FAILURE;
        };
        let commands = self.team_remove();
        println!("  {name}: connected. This signs out and removes its entry {TEAM}.\n");
        for args in &commands {
            println!("  {program} {args}");
        }
        println!("    Changes {}\n", file.display());
        match ask(
            &format!("Disconnect {name} from {url} in every folder?"),
            yes,
        ) {
            Some(true) => {}
            Some(false) => {
                println!("  {name}: its entry stays.");
                return 0;
            }
            None => {
                println!("  {name}: its entry stays. To run these commands, add `--yes`.");
                return exit::USAGE;
            }
        }
        if self.settings(home) == file && entry().as_ref() == Some(&now) {
            let _ = self.run_team(&path, &commands, home, None);
        }
        if entry() != Some(Value::Null) {
            println!("  {name}: still connected. Run this line again, or to see why:");
            println!("    {program} {}", commands[1]);
            return exit::FAILURE;
        }
        println!("  {name}: not connected to the team server");
        0
    }
}

/// One entry to add, or to complete.
struct Step<'a> {
    client: Client,
    program: PathBuf,
    file: PathBuf,
    server: Option<&'a Server>,
    commands: Vec<String>,
}

/// Returns the exit code.
#[allow(clippy::print_stdout)]
pub(super) fn disconnect(yes: bool, home: &Path, root: &Path) -> u8 {
    println!("Coding agents");
    let Some((trees, folders)) = places(home, Some(root)) else {
        println!("  not checked. Run `fyrr init --remove` again.");
        return exit::FAILURE;
    };
    let codes = [CLAUDE, CODEX].map(|client| client.disconnect(yes, home, &trees, &folders));
    let added = |client: Client| server::added(home, &client.settings(home))["url"].take();
    if let Some(Value::String(url)) = [CLAUDE, CODEX]
        .map(added)
        .into_iter()
        .find(Value::is_string)
    {
        println!("  The team server stays connected in every folder. To disconnect it, run:");
        println!("    fyrr init --remove --server {url}");
    }
    codes.into_iter().max().unwrap_or_default()
}

/// Disconnect the clients from the team server at this address, in every folder.
/// It concerns no repository. Returns the exit code.
#[allow(clippy::print_stdout)]
pub(super) fn leave(yes: bool, home: &Path, url: &str) -> u8 {
    println!("Team server {url}");
    let (trees, _) = places(home, None).unwrap_or_default();
    let codes = [CLAUDE, CODEX].map(|client| client.leave(yes, home, &trees, url));
    codes.into_iter().max().unwrap_or_default()
}

/// List the clients and connect the missing ones after one confirmation. In a
/// repository that means `fyrr mcp`, with a server also the team server. A
/// problem with a client never fails the setup of the repository. Returns the
/// exit code.
#[allow(clippy::print_stdout)]
pub(super) fn connect(yes: bool, root: Option<&Path>, server: Option<&Server>) -> u8 {
    let home = env::home_dir().and_then(|home| home.canonicalize().ok());
    let home = home.unwrap_or_default();
    let Some((trees, folders)) = places(&home, root) else {
        println!("\nCoding agents\n  not checked. Run `fyrr init` again.");
        return server.map_or(0, |_| exit::FAILURE);
    };
    let mut steps = Vec::new();
    for server in [root.map(|_| None), server.map(Some)].into_iter().flatten() {
        match server {
            None => println!("\nCoding agents"),
            Some(server) => println!("\nTeam server {}", server.url),
        }
        for client in [CLAUDE, CODEX] {
            let Some(program) = on_path(client.program, &trees) else {
                println!("  {}: not found on PATH", client.name);
                continue;
            };
            let (state, commands) = client.look(&home, &folders, server);
            let add = server.map_or(client.add.to_owned(), |server| client.team_add(server));
            client.report(state.as_ref(), &add);
            if matches!(state, Some(State::Left(TAKEN, _))) {
                let program = client.program;
                let all = read(&client.settings(&home)).unwrap_or_default();
                let here = client.own(&all, &folders).is_some_and(Value::is_object);
                let scope = match (program, here) {
                    ("codex", _) => "",
                    (_, true) => " --scope local",
                    (_, false) => " --scope user",
                };
                println!(
                    "    That entry keeps working. To use both, add it again under another name, such as\n    \
                     fyrr-notes or fyrr-team. Then run `{program} mcp remove fyrr{scope}` and `fyrr init` again."
                );
            }
            if !commands.is_empty() {
                let file = client.settings(&home);
                steps.push(Step {
                    client,
                    program,
                    file,
                    server,
                    commands,
                });
            }
        }
    }
    if steps.iter().any(|step| step.server.is_none()) && lasting(&trees) != Some(true) {
        println!(
            "\nTo connect them to `fyrr mcp`, install fyrr so that `fyrr` on PATH is this program\n\
             in every shell and outside this repository, for example with `uv tool install fyrr`.\n\
             Then run `fyrr init` again."
        );
        steps.retain(|step| step.server.is_some());
    }
    if !steps.is_empty() {
        println!("\nThese commands connect them:");
        for step in &steps {
            println!();
            for args in &step.commands {
                println!("  {} {args}", step.client.program);
            }
            println!("    Changes {}", step.file.display());
            match step.server {
                None => println!("    Applies to {}", step.client.scope),
                Some(_) => println!(
                    "    Applies to EVERY folder you open with {}",
                    step.client.name
                ),
            }
        }
        if let Some(server) = steps.iter().find_map(|step| step.server) {
            println!(
                "\nThe entry {TEAM} holds for EVERY folder. From any project, your agent can then\n\
                 send its questions to {}\n\
                 Your browser opens for the company sign-in, once for each client.",
                server.url
            );
        }
        println!();
        match ask("Run them now?", yes) {
            Some(true) => run_steps(&steps, &home, &folders),
            Some(false) => {
                println!("Nothing was connected.");
                return 0;
            }
            None => {
                println!("Nothing was connected. To run these commands, add `--yes`.");
                return server.map_or(0, |_| exit::USAGE);
            }
        }
    }
    if server.is_none() {
        return 0;
    }
    let clients = [CLAUDE, CODEX].into_iter();
    let clients = clients.filter(|client| on_path(client.program, &trees).is_some());
    let states: Vec<_> = clients
        .filter_map(|client| client.look(&home, &folders, server).0)
        .collect();
    if states.iter().any(|state| matches!(state, State::Connected)) {
        println!(
            "\nAsk your agent as usual, in any folder. For example:\n  \
             How do we restore a backup? Link the source.\n\
             After your first sign-in, the server can need up to a minute to let you in."
        );
    } else if !states.iter().any(|state| matches!(state, State::Open)) {
        println!("\nNo client is connected to the team server.");
        return exit::FAILURE;
    }
    0
}

#[allow(clippy::print_stdout)]
fn run_steps(steps: &[Step<'_>], home: &Path, folders: &[PathBuf]) {
    let mut changed = false;
    for step in steps {
        let Step {
            client,
            program,
            file,
            server,
            commands,
        } = step;
        let name = client.name;
        if client.settings(home) != *file {
            println!("  {name}: its settings moved. Run `fyrr init` again.");
            continue;
        }
        // Codex replaces an entry that appeared while the question waited.
        let (mut state, now) = client.look(home, folders, *server);
        if now == *commands {
            if server.is_some() {
                if client.run_team(program, commands, home, *server).is_err() {
                    println!("  {name}: fyrr cannot write its private state, so it stopped.");
                }
            } else {
                client.run(program, &commands[0]);
            }
            // The entry decides. A client can fail after it wrote the entry.
            state = client.look(home, folders, *server).0;
            changed |= matches!(state, Some(State::Connected | State::Open));
        }
        client.report(state.as_ref(), &commands[0]);
        if matches!(state, Some(State::Missing)) {
            println!("    The command added no entry. To see why, run:");
            println!("    {} {}", client.program, commands[0]);
        }
    }
    if changed {
        println!("Restart open sessions to use fyrr.");
    }
}
