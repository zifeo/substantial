//! A script under way: its instance, and the turns between its answers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde_json::Value;

use crate::Error;
use crate::cell::{Asked, Cell};
use crate::guest::{Loaded, refused};
use crate::held::nanos;
use crate::image::Image;
use crate::turn::{Bound, End, Failure, Raised, Script, Turn};
use crate::world::{Limits, World};

/// A script under way. Dropping it ends it.
pub struct Running {
    cell: Cell,
    answer: Asked,
    again: Asked,
    /// The names of the calls it may make.
    calls: BTreeSet<String>,
    waiting: BTreeSet<u32>,
    /// The calls answered with a failure.
    failed: BTreeSet<u32>,
    ended: Option<End>,
}

impl std::fmt::Debug for Running {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Running")
            .field("waiting", &self.waiting)
            .field("ended", &self.ended)
            .finish()
    }
}

impl Running {
    pub(crate) fn start(
        loaded: &Loaded,
        script: &Script<'_>,
        limits: Limits,
        world: World,
        check: bool,
    ) -> Result<(Self, Turn), Error> {
        #[derive(Serialize)]
        struct Start<'a> {
            #[serde(flatten)]
            script: &'a Script<'a>,
            functions: Vec<&'a str>,
            variables: &'a BTreeMap<String, String>,
            check: bool,
        }
        let start = Start {
            script,
            functions: world.names(),
            variables: &world.variables,
            check,
        };
        let text = serde_json::to_vec(&start);
        let text = text.map_err(|e| Error::Guest(e.to_string()))?;
        let mut cell = Cell::open(loaded, limits, world.clone()).map_err(refused)?;
        let start = cell.function("guest_start").map_err(refused)?;
        let mut running = Self {
            answer: cell.function("guest_answer").map_err(refused)?,
            again: cell.function("guest_again").map_err(refused)?,
            cell,
            calls: script.calls.iter().map(|&name| name.to_owned()).collect(),
            waiting: BTreeSet::new(),
            failed: BTreeSet::new(),
            ended: None,
        };
        let turn = running.turn(&start, &text, Duration::ZERO);
        Ok((running, turn))
    }

    // § one rajfbdzkq@t1k6q
    /// What the memory of a guest becomes as it loads `source`, the embedder's prelude.
    pub(crate) fn embed(loaded: &Loaded, source: &str) -> Result<Image, Error> {
        // The embedder's own code, which no bound is for.
        let limits = Limits {
            memory: usize::MAX,
            compute: Duration::MAX,
            text: usize::MAX,
        };
        let mut cell = Cell::open(loaded, limits, World::default()).map_err(refused)?;
        let load = cell.function::<()>("guest_prelude");
        let load = load.map_err(|_| Error::Guest("it takes no prelude".into()))?;
        let before = cell.memory().to_vec();
        match cell.tell(&load, source.as_bytes()) {
            Ok(()) => Ok(Image::between(&before, cell.memory())),
            Err(e) => Err(Error::Prelude(match cell.bound(&e) {
                Bound::Engine(why) => why,
                other => format!("{other:?}"),
            })),
        }
    }

    /// Moves the time the script reads.
    pub fn set_time(&mut self, time: SystemTime) {
        self.cell.held().time = Some(nanos(time));
    }

    /// The bytes the script holds, its engine's included.
    pub fn memory(&self) -> usize {
        self.cell.memory().len()
    }

    // § one qxt22jdjp.a@ck23x
    /// Answers the call `id` and gives the next turn. The answer of a call that nothing awaits, as
    /// a call the script cancelled, gives an empty turn, and a script that ended gives its end.
    pub fn answer(&mut self, id: u32, result: Result<Value, Failure>) -> Turn {
        self.answer_after(Duration::ZERO, id, result)
    }

    /// As [`answer`](Self::answer), within what the script has left of the time of its last turn: for
    /// an answer that costs nothing to ask for, such as a refusal, which a script could ask for
    /// without end.
    pub fn answer_within(&mut self, id: u32, result: Result<Value, Failure>) -> Turn {
        // § one bcpsx7j6g.c@vnb07
        let spent = self.cell.held().spent;
        self.answer_after(spent, id, result)
    }

    fn answer_after(&mut self, spent: Duration, id: u32, result: Result<Value, Failure>) -> Turn {
        #[derive(Serialize)]
        struct Answer {
            id: u32,
            result: Result<Value, Failure>,
        }
        if self.ended.is_some() || !self.waiting.remove(&id) {
            return Turn {
                end: self.ended.clone(),
                ..Turn::default()
            };
        }
        if result.is_err() {
            self.failed.insert(id);
        }
        self.give(&self.answer.clone(), &Answer { id, result }, spent)
    }

    // § one aqwp37e26@hzrf9
    /// Calls the function of a script that ended with a value again, with `input`: it finds its
    /// globals as the calls before left them. `None` where the script still waits, or where an
    /// error or a bound ended it, and it is to be started anew.
    pub fn again(&mut self, input: &Value) -> Option<Turn> {
        #[derive(Serialize)]
        struct Again<'a> {
            input: &'a Value,
        }
        // § one aqwp37e26.b@rayfr
        if !matches!(self.ended, Some(End::Done(_))) {
            return None;
        }
        // § one aqwp37e26.a@jjmrf
        self.waiting = BTreeSet::new();
        self.failed = BTreeSet::new();
        Some(self.give(&self.again.clone(), &Again { input }, Duration::ZERO))
    }

    fn give(&mut self, f: &Asked, given: &impl Serialize, spent: Duration) -> Turn {
        match serde_json::to_vec(given) {
            Ok(text) => self.turn(f, &text, spent),
            Err(e) => self.ends(Turn::stopped(Bound::Engine(e.to_string()))),
        }
    }

    fn turn(&mut self, f: &Asked, text: &[u8], spent: Duration) -> Turn {
        let mut turn = match self.cell.ask(f, text, spent, given) {
            Ok(turn) => self.checked(turn),
            Err(e) => {
                let bound = self.cell.bound(&e);
                let line = self.cell.line();
                let end = Some(End::Stopped { bound, line });
                Turn {
                    end,
                    ..Turn::default()
                }
            }
        };
        turn.printed = self.cell.held().lines();
        self.ends(turn)
    }

    fn ends(&mut self, turn: Turn) -> Turn {
        // § one qxt22jdjp.c@cztet
        self.ended.clone_from(&turn.end);
        turn
    }

    /// The turn as the embedder may trust it: each call is new, and a script at rest has one.
    fn checked(&mut self, mut turn: Turn) -> Turn {
        // A script may write the id of any call in its error.
        if let Some(End::Failed { call, .. }) = &mut turn.end {
            *call = call.filter(|id| self.failed.contains(id));
        }
        for call in &turn.calls {
            if !self.calls.contains(&call.name) {
                let what = format!(
                    "the guest makes the call {:?}, which nobody offers",
                    call.name
                );
                return Turn::stopped(Bound::Engine(what));
            }
            if !self.waiting.insert(call.id) {
                let what = format!("the guest makes the call {} twice", call.id);
                return Turn::stopped(Bound::Engine(what));
            }
        }
        for dropped in &turn.dropped {
            self.waiting.remove(dropped);
        }
        // § one qxt22jdjp.d@bgat3
        if turn.end.is_none() && self.waiting.is_empty() {
            let stuck = failed("Stuck", "the script waits for nothing that will come");
            return Turn {
                end: stuck.end,
                ..turn
            };
        }
        turn
    }
}

/// The turn that a guest gave, as text.
fn given(text: &[u8]) -> wasmtime::Result<Turn> {
    match serde_json::from_slice(text) {
        Ok(turn) => Ok(turn),
        Err(e) if e.to_string().starts_with("recursion limit exceeded") => {
            Ok(failed("TooDeep", "a value is nested too deep to cross"))
        }
        Err(e) if e.to_string().starts_with("number out of range") => Ok(failed(
            "TooLarge",
            "a number is larger than any that crosses",
        )),
        Err(e) => wasmtime::bail!("the guest gives no turn: {e}"),
    }
}

fn failed(kind: &str, message: &str) -> Turn {
    let error = Raised {
        kind: kind.into(),
        message: message.into(),
        line: None,
    };
    Turn {
        end: Some(End::Failed { call: None, error }),
        ..Turn::default()
    }
}
