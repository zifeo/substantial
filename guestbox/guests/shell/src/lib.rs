//! A bash as a guest: bashkit, with its own sed, awk, jq and the rest, over files in memory. The
//! calls and the functions of the embedder are commands. The contract is in ../README.md.
//!
//! A command `name a b` is the call `name` with the arguments `["a", "b"]` and what it reads, a text
//! or `null`. Its answer is what it writes: a text, or `{ "stdout", "stderr", "status" }`, or any other
//! JSON, written as such. A failure is its message on the standard error and the status 1. What is no
//! text crosses as `{ "base64" }`, each way.

mod fs;
mod http;
mod world;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use bashkit::{
    Bash, ExecResult, ExecutionEvent, ExecutionHandle, ExecutionLimits, HostCallId,
    NetworkAllowlist, SessionLimits, StreamData,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::oneshot::Sender;

/// Folders of a script's files, where the embedder names one without its own.
const HOME: &str = "/home/user";

// Only these opt-in interpreter bridges receive the shell's working directory.
const INTERPRETERS: [(&str, &str); 3] = [
    ("python3", "guestbox.python3"),
    ("js", "guestbox.js"),
    ("luau", "guestbox.luau"),
];

#[derive(Deserialize)]
struct Start {
    source: String,
    #[serde(default)]
    input: Value,
    #[serde(default)]
    calls: Vec<String>,
    #[serde(default)]
    functions: Vec<String>,
    #[serde(default)]
    variables: BTreeMap<String, String>,
    /// Files, by their path.
    #[serde(default)]
    modules: BTreeMap<String, String>,
    #[serde(default)]
    check: bool,
}

#[derive(Deserialize)]
struct Answer {
    id: u32,
    result: Result<Value, Failure>,
}

#[derive(Deserialize)]
struct Again {
    input: Value,
}

#[derive(Deserialize)]
struct Failure {
    message: String,
}

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

enum Waits {
    Command(HostCallId),
    Request(Sender<Result<Value, Failure>>),
}

struct Script {
    run: ExecutionHandle,
    source: String,
    functions: Vec<String>,
    http: http::Http,
    /// The call it waits for, by its id, and where its answer goes.
    waits: Option<(u32, Waits)>,
    made: u32,
}

/// Every bound but these is the host's: a shell's own limits would end a script by what it does and
/// not by what it costs.
fn limits() -> ExecutionLimits {
    let most = usize::MAX / 4;
    let mut limits = ExecutionLimits::new()
        .max_commands(most)
        .max_loop_iterations(most)
        .max_total_loop_iterations(most);
    limits.max_work_units = u64::MAX / 4;
    limits.max_aggregate_input_bytes = u64::MAX / 4;
    limits.max_live_intermediate_bytes = u64::MAX / 4;
    limits.max_stdout_bytes = most / 2;
    limits.max_stderr_bytes = most / 2;
    limits.timeout = Duration::from_secs(1 << 30);
    limits.parser_timeout = Duration::from_secs(1 << 30);
    limits
}

fn result_of(answer: Result<Value, Failure>) -> ExecResult {
    let mut result = ExecResult::ok(String::new());
    match answer {
        Err(failure) => return ExecResult::err(format!("{}\n", failure.message), 1),
        Ok(Value::Null) => {}
        Ok(Value::Object(given)) if given.contains_key("status") => {
            let written = |name| given.get(name).and_then(http::crossed).unwrap_or_default();
            result.stdout = written("stdout").into();
            result.stderr = written("stderr").into();
            result.exit_code = given["status"].as_i64().unwrap_or(1) as i32;
        }
        Ok(other) => {
            let written = http::crossed(&other).unwrap_or_else(|| format!("{other}\n").into());
            result.stdout = written.into();
        }
    }
    result
}

fn run(shell: Bash, source: &str, input: Value) -> ExecutionHandle {
    let stdin = match input {
        Value::Null => Vec::new(),
        other => http::crossed(&other).unwrap_or_else(|| other.to_string().into()),
    };
    // On the script's first line, which keeps its number.
    let seed = world::draw().map_or("unset RANDOM SRANDOM; ".into(), |n| {
        format!("RANDOM={}; ", n % 32768)
    });
    let options = bashkit::ExecOptions::new()
        .stdin(stdin)
        .streaming(Box::new(|stdout, stderr| {
            world::print(stdout.as_bytes());
            world::print(stderr.as_bytes());
        }));
    shell.start_execution_with_options(format!("{seed}{source}"), options)
}

/// The end of a script that is read and not run.
fn checked(source: &str) -> Value {
    match bashkit::parser::Parser::new(source).parse() {
        Ok(_) => json!({ "end": { "Done": null } }),
        Err(e) => failed(e.to_string()),
    }
}

fn failed(message: String) -> Value {
    json!({ "end": { "Failed": { "call": null, "error": { "kind": "ShellError", "message": message, "line": null } } } })
}

impl Script {
    fn start(given: Start) -> Self {
        let mut session = SessionLimits::new();
        session.max_total_commands = u64::MAX / 4;
        let mut shell = Bash::builder().limits(limits()).session_limits(session);
        let has_time = world::now().is_some();
        if !has_time {
            shell = shell.builtin("date", Box::new(world::NoTime));
        }
        if !given
            .calls
            .iter()
            .chain(&given.functions)
            .any(|name| name == "sleep")
        {
            shell = shell.builtin("sleep", Box::new(world::NoSleep));
        }
        for (name, value) in given.variables {
            shell = shell.env(name, value);
        }
        for (path, text) in given.modules {
            let path = match path.starts_with('/') {
                true => path,
                false => format!("{HOME}/{path}"),
            };
            shell = shell.mount_text(path, text);
        }
        let http = http::Http::default();
        // § one bxfh6cg5v@zqeg5
        let mounted = given.functions.iter().any(|name| name == fs::MOUNT);
        for name in given.calls.iter().chain(&given.functions) {
            // § bxfh6cg5v@ktd8v
            if mounted && name == fs::MOUNT {
                continue;
            }
            if let Some(&(command, _)) = INTERPRETERS.iter().find(|(_, key)| name == key)
                && given.functions.contains(name)
            {
                shell = shell.host_call_builtin(command);
                continue;
            }
            // § end
            shell = match name == http::CALL && given.calls.contains(name) {
                // The embedder refuses what a script may not ask.
                true => shell
                    .network(NetworkAllowlist::allow_all())
                    .http_transport(Arc::new(http.clone())),
                false => shell.host_call_builtin(name),
            };
        }
        let mut shell = shell.build();
        if mounted {
            // § bxfh6cg5v@mzmyz
            shell
                .mount("/workspace", Arc::new(fs::Files))
                .expect("a fresh mount");
        }
        if given.calls.iter().any(|name| name == http::CALL) {
            let defined = std::pin::pin!(shell.exec(include_str!("curl.sh")))
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(defined, Poll::Ready(Ok(_))), "{defined:?}");
        }
        Self {
            run: run(shell, &given.source, given.input),
            source: given.source,
            functions: given.functions,
            http,
            waits: None,
            made: 0,
        }
    }

    /// Runs the script again, over the files and the variables it left.
    fn again(self, input: Value) -> Self {
        self.http.clear();
        let shell = self.run.into_bash().expect("the script ended");
        Self {
            run: run(shell, &self.source, input),
            waits: None,
            ..self
        }
    }

    /// The next event, `None` where the shell waits for no command.
    fn next(&mut self) -> Option<bashkit::Result<ExecutionEvent>> {
        // A pipeline yields and wakes itself: only a poll that woke nobody waits for the host.
        let mut next = std::pin::pin!(self.run.next_event());
        let woken = Arc::new(Woken(true.into()));
        let waker = woken.clone().into();
        while woken.0.swap(false, Ordering::Relaxed) {
            if let Poll::Ready(event) = next.as_mut().poll(&mut Context::from_waker(&waker)) {
                return Some(event);
            }
        }
        None
    }

    fn call(&mut self, name: &str, args: Value, waits: Waits) -> Value {
        let id = self.made;
        self.made += 1;
        self.waits = Some((id, waits));
        json!({ "calls": [{ "id": id, "name": name, "args": args }] })
    }

    fn turn(&mut self) -> Value {
        loop {
            return match self.next() {
                None if let Some((request, answer)) = self.http.next() => {
                    self.call(http::CALL, json!([request]), Waits::Request(answer))
                }
                None => failed("the script waits for nothing that will come".into()),
                Some(Err(e)) => failed(e.to_string()),
                Some(Ok(ExecutionEvent::Complete(r))) => {
                    let written = |stream: &StreamData| http::crossing(stream.as_bytes());
                    let (stdout, stderr) = (written(&r.stdout), written(&r.stderr));
                    json!({ "end": { "Done": { "stdout": stdout, "stderr": stderr, "status": r.exit_code } } })
                }
                Some(Ok(ExecutionEvent::HostCall(call))) => {
                    let (name, stdin) = (
                        call.command().to_owned(),
                        call.stdin().map(|stdin| http::crossing(stdin.as_bytes())),
                    );
                    // § bxfh6cg5v@efepy
                    let bridge = INTERPRETERS.iter().find(|(command, key)| {
                        name == *command && self.functions.iter().any(|s| s == key)
                    });
                    let (name, args) = if let Some(&(_, key)) = bridge {
                        (key.to_owned(), json!([call.args(), stdin, call.cwd()]))
                    } else {
                        (name, json!([call.args(), stdin]))
                    };
                    // § end
                    if self.functions.contains(&name) {
                        let answer =
                            world::function(&json!({ "name": name, "args": args }).to_string());
                        let id = call.id();
                        match self.run.resume(id, result_of(answer)) {
                            Ok(()) => continue,
                            Err(e) => failed(e.to_string()),
                        }
                    } else {
                        self.call(&name, args, Waits::Command(call.id()))
                    }
                }
            };
        }
    }

    fn answer(&mut self, given: Answer) -> Value {
        match self.waits.take() {
            Some((id, waits)) if id == given.id => {
                match waits {
                    // A command that was given up listens no more.
                    Waits::Request(answer) => drop(answer.send(given.result)),
                    Waits::Command(call) => {
                        let resumed = self.run.resume(call, result_of(given.result));
                        resumed.expect("the shell waits for this command");
                    }
                }
                self.turn()
            }
            other => {
                self.waits = other;
                json!({})
            }
        }
    }
}

static mut SCRIPT: Option<Script> = None;
static mut SAID: String = String::new();

fn give(text: String) -> u64 {
    let text = Box::leak(text.into_boxed_str());
    (text.as_ptr() as u64) << 32 | text.len() as u64
}

#[unsafe(export_name = "wizer-initialize")]
extern "C" fn initialize() {
    // SAFETY: one thread, and no turn is under way, here and below.
    std::panic::set_hook(Box::new(|info| unsafe { SAID = info.to_string() }));
}

#[unsafe(no_mangle)]
extern "C" fn guest_panic() -> u64 {
    // SAFETY: as above.
    let said = unsafe { &*(&raw const SAID) };
    (said.as_ptr() as u64) << 32 | said.len() as u64
}

#[unsafe(no_mangle)]
extern "C" fn guest_alloc(len: usize) -> *mut u8 {
    vec![0u8; len].leak().as_mut_ptr()
}

/// # Safety
///
/// `at` and `len` are those of a text given by `guest_alloc` or by a turn.
#[unsafe(no_mangle)]
unsafe extern "C" fn guest_free(at: *mut u8, len: usize) {
    // SAFETY: the caller's.
    drop(unsafe { Vec::from_raw_parts(at, len, len) });
}

/// # Safety
///
/// As `guest_free`, for all below.
#[unsafe(no_mangle)]
unsafe extern "C" fn guest_start(at: *const u8, len: usize) -> u64 {
    // SAFETY: the caller's.
    let text = unsafe { std::slice::from_raw_parts(at, len) };
    let given: Start = serde_json::from_slice(text).expect("a start");
    if given.check {
        return give(checked(&given.source).to_string());
    }
    // SAFETY: one thread, and no turn is under way.
    let script = unsafe { (*(&raw mut SCRIPT)).insert(Script::start(given)) };
    give(script.turn().to_string())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn guest_answer(at: *const u8, len: usize) -> u64 {
    // SAFETY: the caller's.
    let text = unsafe { std::slice::from_raw_parts(at, len) };
    let given = serde_json::from_slice(text).expect("an answer");
    // SAFETY: one thread, and no turn is under way.
    let script = unsafe { (*(&raw mut SCRIPT)).as_mut() };
    give(script.expect("a script").answer(given).to_string())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn guest_again(at: *const u8, len: usize) -> u64 {
    // SAFETY: the caller's.
    let text = unsafe { std::slice::from_raw_parts(at, len) };
    let given: Again = serde_json::from_slice(text).expect("an input");
    // SAFETY: one thread, and no turn is under way.
    let kept = unsafe { &mut *(&raw mut SCRIPT) };
    let script = kept.take().expect("a script").again(given.input);
    give(kept.insert(script).turn().to_string())
}
