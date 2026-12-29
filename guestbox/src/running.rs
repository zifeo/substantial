//! A script under way: its instance, and the turns between its answers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde_json::Value;
use wasmtime::{Instance, Memory, Store, Trap, TypedFunc, UpdateDeadline};

use crate::Error;
use crate::guest::{Loaded, refused};
use crate::held::{Held, nanos, now};
use crate::image::Image;
use crate::turn::{Bound, End, Failure, Raised, Script, Turn};
use crate::world::{Limits, World};

type TurnFunction = TypedFunc<(u32, u32), u64>;

/// How many ticks of the clock a guest that was told has to stop by itself.
const GRACE: u64 = 2;

/// A script under way. Dropping it ends it.
pub struct Running {
    store: Store<Held>,
    memory: Memory,
    alloc: TypedFunc<u32, u32>,
    free: TypedFunc<(u32, u32), ()>,
    answer: TurnFunction,
    again: TurnFunction,
    panic: TypedFunc<(), u64>,
    /// The line where a script stopped, for a guest that tells it.
    line: Option<TypedFunc<(), u32>>,
    text: usize,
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

/// Runs what waits for nothing outside: a guest runs on a stack of its own, and only wasmtime itself
/// yields, as it collects the guest's exceptions, to be asked again at once.
pub(crate) fn at_once<T>(run: impl Future<Output = T>) -> T {
    let mut run = std::pin::pin!(run);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(ended) = run.as_mut().poll(&mut cx) {
            return ended;
        }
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
        let calls = script.calls.iter().map(|&name| name.to_owned()).collect();
        let (mut running, instance) =
            Self::open(loaded, limits, world.clone(), calls).map_err(refused)?;
        let start = instance.get_typed_func(&mut running.store, "guest_start");
        let turn = running.turn(&start.map_err(refused)?, &text, Duration::ZERO);
        Ok((running, turn))
    }

    // § one rajfbdzkq@752x1
    /// What the memory of a guest becomes as it loads `source`, the embedder's prelude.
    pub(crate) fn embed(loaded: &Loaded, source: &str) -> Result<Image, Error> {
        // The embedder's own code, which no bound is for.
        let limits = Limits {
            memory: usize::MAX,
            compute: Duration::MAX,
            text: usize::MAX,
        };
        let (mut running, instance) =
            Self::open(loaded, limits, World::default(), BTreeSet::new()).map_err(refused)?;
        let load = instance.get_typed_func::<(u32, u32), ()>(&mut running.store, "guest_prelude");
        let load = load.map_err(|_| Error::Guest("it takes no prelude".into()))?;
        let before = running.memory.data(&running.store).to_vec();
        match at_once(running.load(&load, source.as_bytes())) {
            Ok(()) => Ok(Image::between(&before, running.memory.data(&running.store))),
            Err(e) => Err(Error::Prelude(match running.bound(&e) {
                Bound::Engine(why) => why,
                other => format!("{other:?}"),
            })),
        }
    }

    async fn load(
        &mut self,
        load: &TypedFunc<(u32, u32), ()>,
        source: &[u8],
    ) -> wasmtime::Result<()> {
        let len = u32::try_from(source.len())?;
        let at = self.alloc.call_async(&mut self.store, len).await?;
        self.memory.write(&mut self.store, at as usize, source)?;
        load.call_async(&mut self.store, (at, len)).await?;
        self.free.call_async(&mut self.store, (at, len)).await
    }

    /// An instance of the guest as its scripts find it, no turn begun.
    fn open(
        loaded: &Loaded,
        limits: Limits,
        world: World,
        calls: BTreeSet<String>,
    ) -> wasmtime::Result<(Self, Instance)> {
        let engine = loaded.linked.module().engine();
        let held = Held::new(limits.memory, limits.compute, world);
        let mut store = Store::new(engine, held);
        store.data_mut().text = limits.text;
        store.limiter(|held| held);
        // § bcpsx7j6g@a64k2
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|mut store| {
            let held = store.data();
            if now().saturating_sub(held.began) <= held.compute {
                return Ok(UpdateDeadline::Continue(1));
            }
            // A guest that can is told first: it stops at the next line of its script, which it knows.
            if let Some((memory, at, word)) = held.watch.filter(|_| !held.warned) {
                if at as usize > memory.data_size(&store).saturating_sub(4) {
                    wasmtime::bail!("the guest names a word outside its memory");
                }
                // SAFETY: the four bytes are in the guest's memory, checked above, and its code, the
                // only one that reads them, waits for this call.
                unsafe {
                    let word_at = memory.data_ptr(&store).add(at as usize).cast();
                    std::ptr::write_unaligned(word_at, word.to_le_bytes());
                }
                store.data_mut().warned = true;
                return Ok(UpdateDeadline::Continue(GRACE));
            }
            // § one bcpsx7j6g.b@tdq9x
            Ok(UpdateDeadline::Interrupt)
        });
        // § end bcpsx7j6g
        let instance = at_once(loaded.linked.instantiate_async(&mut store))?;
        let mut running = Self::of(store, &instance, limits.text, calls)?;
        if let Some(image) = &loaded.embedded {
            image.restore(running.memory, &mut running.store)?;
        }
        running.watch(&instance)?;
        Ok((running, instance))
    }

    fn of(
        mut store: Store<Held>,
        instance: &Instance,
        text: usize,
        calls: BTreeSet<String>,
    ) -> wasmtime::Result<Self> {
        let memory = instance.get_memory(&mut store, "memory");
        Ok(Self {
            memory: memory.ok_or_else(|| wasmtime::format_err!("it exports no memory"))?,
            alloc: instance.get_typed_func(&mut store, "guest_alloc")?,
            free: instance.get_typed_func(&mut store, "guest_free")?,
            answer: instance.get_typed_func(&mut store, "guest_answer")?,
            again: instance.get_typed_func(&mut store, "guest_again")?,
            panic: instance.get_typed_func(&mut store, "guest_panic")?,
            line: instance.get_typed_func(&mut store, "guest_line").ok(),
            store,
            text,
            calls,
            waiting: BTreeSet::new(),
            failed: BTreeSet::new(),
            ended: None,
        })
    }

    /// Asks the guest which word stops it, if it has one.
    fn watch(&mut self, instance: &Instance) -> wasmtime::Result<()> {
        let watch = instance.get_typed_func::<(), u64>(&mut self.store, "guest_watch");
        if let Ok(watch) = watch {
            let told = at_once(watch.call_async(&mut self.store, ()))?;
            let word = ((told >> 32) as u32, told as u32);
            self.store.data_mut().watch = Some((self.memory, word.0, word.1));
        }
        Ok(())
    }

    /// Moves the time the script reads.
    pub fn set_time(&mut self, time: SystemTime) {
        self.store.data_mut().time = Some(nanos(time));
    }

    /// The bytes the script holds, its engine's included.
    pub fn memory(&self) -> usize {
        self.memory.data_size(&self.store)
    }

    // § one qxt22jdjp.a@e1tsf
    /// Answers the call `id` and gives the next turn. The answer of a call that nothing awaits, as
    /// a call the script cancelled, gives an empty turn, and a script that ended gives its end.
    pub fn answer(&mut self, id: u32, result: Result<Value, Failure>) -> Turn {
        self.answer_after(Duration::ZERO, id, result)
    }

    /// As [`answer`](Self::answer), within what the script has left of the time of its last turn: for
    /// an answer that costs nothing to ask for, such as a refusal, which a script could ask for
    /// without end.
    pub fn answer_within(&mut self, id: u32, result: Result<Value, Failure>) -> Turn {
        // § one bcpsx7j6g.c@3nkmb
        self.answer_after(self.store.data().spent, id, result)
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

    // § one aqwp37e26@7drrx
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

    fn give(&mut self, f: &TurnFunction, given: &impl Serialize, spent: Duration) -> Turn {
        match serde_json::to_vec(given) {
            Ok(text) => self.turn(f, &text, spent),
            Err(e) => self.ends(Turn::stopped(Bound::Engine(e.to_string()))),
        }
    }

    fn turn(&mut self, f: &TurnFunction, text: &[u8], spent: Duration) -> Turn {
        let held = self.store.data_mut();
        held.began = now().saturating_sub(spent);
        held.asked = 0;
        let crossed = at_once(self.cross(f, text));
        let held = self.store.data_mut();
        held.spent = now().saturating_sub(held.began);
        let mut turn = match crossed {
            Ok(turn) => {
                self.calm();
                self.checked(turn)
            }
            Err(e) => {
                let bound = self.bound(&e);
                let line = self.line();
                let end = Some(End::Stopped { bound, line });
                Turn {
                    end,
                    ..Turn::default()
                }
            }
        };
        let held = self.store.data_mut();
        turn.printed = held.lines();
        self.ends(turn)
    }

    /// Takes back the word written in a turn that ended before it saw it.
    fn calm(&mut self) {
        let held = self.store.data_mut();
        if std::mem::take(&mut held.warned)
            && let Some((memory, at, _)) = held.watch
        {
            let word = memory.write(&mut self.store, at as usize, &[0; 4]);
            word.expect("it was written there before");
        }
    }

    /// The line where the script stopped.
    fn line(&mut self) -> Option<u32> {
        let line = self.line.clone()?;
        let held = self.store.data_mut();
        // The guest has a moment to say it, whatever the script spent.
        held.began = now();
        held.warned = true;
        let line = at_once(line.call_async(&mut self.store, ())).ok()?;
        (line > 0).then_some(line)
    }

    fn ends(&mut self, turn: Turn) -> Turn {
        // § one qxt22jdjp.c@cztet
        self.ended.clone_from(&turn.end);
        turn
    }

    async fn cross(&mut self, f: &TurnFunction, text: &[u8]) -> wasmtime::Result<Turn> {
        let len = u32::try_from(text.len())?;
        let at = self.alloc.call_async(&mut self.store, len).await?;
        self.memory.write(&mut self.store, at as usize, text)?;
        let gave = f.call_async(&mut self.store, (at, len)).await?;
        self.free.call_async(&mut self.store, (at, len)).await?;
        let (at, len) = ((gave >> 32) as u32, gave as u32);
        // § one t9rrpf9ak@5nhzf
        if len as usize > self.text {
            self.store.data_mut().over = Some(Bound::Text);
            wasmtime::bail!("the script gives more text than its bound");
        }
        let turn = match serde_json::from_slice(self.bytes(at, len)) {
            Ok(turn) => turn,
            Err(e) if e.to_string().starts_with("recursion limit exceeded") => {
                failed("TooDeep", "a value is nested too deep to cross")
            }
            Err(e) if e.to_string().starts_with("number out of range") => {
                failed("TooLarge", "a number is larger than any that crosses")
            }
            Err(e) => wasmtime::bail!("the guest gives no turn: {e}"),
        };
        self.free.call_async(&mut self.store, (at, len)).await?;
        Ok(turn)
    }

    fn bytes(&self, at: u32, len: u32) -> &[u8] {
        let data = self.memory.data(&self.store);
        let from = data.get(at as usize..).unwrap_or_default();
        from.get(..len as usize).unwrap_or_default()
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

    // § one y7tw4rvkk@8cv63
    fn bound(&mut self, e: &wasmtime::Error) -> Bound {
        if let Some(bound) = self.store.data_mut().over.take() {
            return bound;
        }
        match e.downcast_ref::<Trap>() {
            Some(Trap::Interrupt) => Bound::Compute,
            Some(Trap::UnreachableCodeReached) if self.store.data().warned => Bound::Compute,
            Some(Trap::StackOverflow) => Bound::Stack,
            _ => Bound::Engine(self.last_words(e)),
        }
    }

    fn last_words(&mut self, e: &wasmtime::Error) -> String {
        // The guest has a moment to say why, whatever the script spent.
        self.store.data_mut().began = now();
        self.store.data_mut().warned = true;
        let said = at_once(self.panic.call_async(&mut self.store, ())).unwrap_or_default();
        let said = self.bytes((said >> 32) as u32, said as u32);
        let mut said =
            String::from_utf8_lossy(&said[..said.len().min(Held::LAST_WORDS)]).into_owned();
        if said.is_empty() {
            said = String::from_utf8_lossy(&self.store.data().last_words)
                .trim()
                .to_owned();
        }
        match said.is_empty() {
            true => e.root_cause().to_string(),
            false => said,
        }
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
