//! What the tests share: a guest compiled once, and an embedder that answers.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use guestbox::{Bound, Call, Checker, End, Failure, Guest, Limits, Raised, Script, Turn, World};
use serde_json::{Value, json};

pub const LIMITS: Limits = Limits {
    memory: 64 << 20,
    compute: Duration::from_secs(1),
    text: 1 << 20,
};

/// Filling a guest's memory can itself take more than 100 ms on a busy runner.
/// Keep the short deadline for tests that actually measure the compute bound.
pub fn compute_for(bound: &Bound) -> Duration {
    if *bound == Bound::Compute {
        Duration::from_millis(100)
    } else {
        Duration::from_secs(5)
    }
}

/// The calls of every test's embedder.
pub const CALLS: [&str; 5] = ["double", "echo", "fail", "never", "sleep"];

/// Compiled once for every test, each of which may be a process of its own: CPython takes seconds.
/// `open` loads it from its file.
fn load<T>(language: &str, open: impl Fn(&Path) -> Result<T, guestbox::Error>) -> T {
    let file = match language {
        "luau-types" => "luau/types.wasm".to_owned(),
        language => format!("{language}/engine.wasm"),
    };
    let path = format!("{}/engines/{file}", env!("CARGO_MANIFEST_DIR"));
    let wasm = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}, run guests/build.sh"));
    let mut hasher = DefaultHasher::new();
    wasm.hash(&mut hasher);
    let kept = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let compiled = kept.join(format!("{language}-{:x}.cwasm", hasher.finish()));
    // One that other settings compiled is refused, and made again.
    open(&compiled).unwrap_or_else(|_| {
        let own = compiled.with_extension(std::process::id().to_string());
        std::fs::write(&own, Guest::precompile(&wasm).unwrap()).unwrap();
        std::fs::rename(&own, &compiled).unwrap();
        open(&compiled).unwrap()
    })
}

/// The type checker of Luau, compiled once.
pub fn checker() -> &'static Checker {
    static CHECKER: OnceLock<Checker> = OnceLock::new();
    // SAFETY: `load` wrote it, in this test or in another.
    CHECKER.get_or_init(|| load("luau-types", |path| unsafe { Checker::open(path) }))
}

/// The guest of `language`, compiled once.
pub fn guest(language: &str) -> &'static Guest {
    static GUESTS: Mutex<BTreeMap<String, &'static Guest>> = Mutex::new(BTreeMap::new());
    let mut guests = GUESTS.lock().unwrap_or_else(|e| e.into_inner());
    // SAFETY: `load` wrote it, in this test or in another.
    let load = || load(language, |path| unsafe { Guest::open(path) });
    (guests.entry(language.to_owned())).or_insert_with(|| Box::leak(Box::new(load())))
}

pub fn javascript() -> &'static Guest {
    guest("javascript")
}

pub fn script<'a>(name: &'a str, source: &'a str, input: &'a Value) -> Script<'a> {
    Script {
        name,
        source,
        input,
        calls: &CALLS,
        modules: BTreeMap::new(),
    }
}

/// What the embedder answers `call`: `None` for one that stays unanswered.
pub fn answer(call: &Call) -> Option<Result<Value, Failure>> {
    match call.name.as_str() {
        "double" => Some(Ok(json!(call.args[0].as_f64().unwrap() * 2.0))),
        "echo" => Some(Ok(call.args.first().cloned().unwrap_or_default())),
        "sleep" => Some(Ok(Value::Null)),
        "fail" => Some(Err(Failure::new("Refused", call.args[0].as_str().unwrap()))),
        _ => None,
    }
}

/// A script run to its end: every turn it gave.
pub struct Ran {
    pub turns: Vec<Turn>,
}

impl Ran {
    pub fn end(&self) -> &End {
        self.turns.last().unwrap().end.as_ref().expect("it ended")
    }

    pub fn value(&self) -> &Value {
        match self.end() {
            End::Done(value) => value,
            other => panic!("{other:?}"),
        }
    }

    pub fn error(&self) -> &Raised {
        match self.end() {
            End::Failed { error, .. } => error,
            other => panic!("{other:?}"),
        }
    }

    pub fn bound(&self) -> &Bound {
        match self.end() {
            End::Stopped { bound, .. } => bound,
            other => panic!("{other:?}"),
        }
    }

    pub fn printed(&self) -> Vec<&str> {
        (self
            .turns
            .iter()
            .flat_map(|t| &t.printed)
            .map(String::as_str))
        .collect()
    }

    pub fn calls(&self) -> Vec<&Call> {
        self.turns.iter().flat_map(|t| &t.calls).collect()
    }
}

/// Runs `script` to its end, its calls answered in the order it made them.
pub fn run_in(guest: &Guest, script: &Script<'_>, limits: Limits, world: World) -> Ran {
    let (mut running, first) = guest.start(script, limits, world).unwrap();
    let mut waiting: Vec<Call> = Vec::new();
    let mut turns = vec![first];
    while turns.last().unwrap().end.is_none() {
        let turn = turns.last().unwrap();
        waiting.extend(turn.calls.iter().cloned());
        waiting.retain(|call| !turn.dropped.contains(&call.id));
        let next = waiting.iter().position(|call| answer(call).is_some());
        let call = waiting.remove(next.unwrap_or_else(|| panic!("all wait: {waiting:?}")));
        turns.push(running.answer(call.id, answer(&call).unwrap()));
    }
    Ran { turns }
}
