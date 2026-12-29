//! A replay of a script: its turns, and the verbs it waits for.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context as Task, Poll};

use futures::future::BoxFuture;
use guestbox::{Call, Running, Turn};
use serde_json::Value;

use super::failures::Raised;
use super::{Loaded, verbs};
use crate::code_time::recorded;
use crate::error::{Error, Result};
use crate::workflow::Context;
use crate::workflow::schedule::Fires;

/// What the verbs that answer at once, called inside a turn, share with the drive.
pub(super) struct Shared {
    pub(super) ctx: Context,
    raised: Mutex<Raised>,
    state: Mutex<State>,
}

#[derive(Default)]
pub(super) struct State {
    /// The conditions of `wait_until` that the script says hold.
    pub(super) held: HashSet<u64>,
    /// The messages that its handlers have not taken, each `{ binding, name, value }`.
    pub(super) messages: VecDeque<Value>,
    /// How many times the script bound handlers.
    pub(super) bindings: u64,
    /// The sagas under way, by the key the script gives each: the context around it, and its own.
    pub(super) sagas: BTreeMap<u64, (Context, Context)>,
    /// The one schedule, locked while a turn is awaited.
    pub(super) fires: Option<Arc<futures::lock::Mutex<Fires>>>,
    /// What the script heard already, of a chain or of a patch.
    pub(super) seen: HashSet<String>,
    /// Whether the run recorded or consumed something since the script was last given new time.
    pub(super) news: bool,
    /// `Context::heard`, as last seen.
    heard: u64,
}

impl Shared {
    pub(super) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("never poisoned")
    }

    pub(super) fn raised(&self) -> MutexGuard<'_, Raised> {
        self.raised.lock().expect("never poisoned")
    }

    /// Whether the run has something new since the script was last given new time.
    fn news(&self) -> bool {
        let heard = self.ctx.heard();
        let mut state = self.state();
        let consumed = std::mem::replace(&mut state.heard, heard) != heard;
        std::mem::take(&mut state.news) || consumed
    }

    /// The context of the saga `key`, the run's own without one.
    pub(super) fn context(&self, key: Option<u64>) -> Result<Context> {
        let Some(key) = key else {
            return Ok(self.ctx.clone());
        };
        let state = self.state();
        let found = state.sagas.get(&key).map(|(_, scoped)| scoped.clone());
        found.ok_or_else(|| Error::InvalidArgument("the saga has ended".into()))
    }
}

/// What the script waits for in one call.
pub(super) enum Waits {
    Verb(BoxFuture<'static, Result<Value>>),
    /// The next message of its handlers.
    Message,
    /// A message or the end of a child, which the run consumed since `Context::heard` was this.
    Heard(u64),
}

struct Waiting {
    id: u32,
    /// Whether the run may have recorded nothing for its answer.
    reads: bool,
    waits: Waits,
    /// Its answer, where it came as the call was made.
    ended: Option<Result<Value>>,
}

pub(super) struct Drive {
    script: Arc<Loaded>,
    shared: Arc<Shared>,
    running: Running,
    turn: Option<Turn>,
    waiting: Vec<Waiting>,
    /// The end of a run that the script does not see, once the sagas it leaves ended.
    leaving: Option<BoxFuture<'static, Result<Value>>>,
}

impl Drive {
    pub(super) fn start(script: Arc<Loaded>, ctx: Context, input: &Value) -> Result<Self> {
        // § one d0cbwysgx@99taz
        let shared = Arc::new(Shared {
            ctx,
            raised: Mutex::default(),
            state: Mutex::default(),
        });
        let world = verbs::functions::of_a_run(&script, &shared);
        let (running, turn) = script.start(input, world)?;
        Ok(Self {
            script,
            shared,
            running,
            turn: Some(turn),
            waiting: Vec::new(),
            leaving: None,
        })
    }

    /// Makes the calls of a turn, in their order, and gives what the run ends with if it does.
    fn take(&mut self, turn: Turn, cx: &mut Task<'_>) -> Option<Result<Value>> {
        for line in turn.printed {
            self.shared.ctx.log.info(line);
        }
        self.waiting.retain(|w| !turn.dropped.contains(&w.id));
        for call in turn.calls {
            let id = call.id;
            self.make(call, cx);
            // Made and given up in one turn: the calls after it find it gone.
            if turn.dropped.contains(&id) {
                self.waiting.retain(|w| w.id != id);
            }
        }
        let ctx = &self.shared.ctx;
        let mut raised = self.shared.raised();
        // § one vx0hcm53y@nt7r9
        Some(raised.ended(&self.script, turn.end?, |e, place| ctx.raised_at(e, place)))
    }

    /// Makes a call, asked once at once, so that the core hears it now, in the order of the script.
    fn make(&mut self, call: Call, cx: &mut Task<'_>) {
        if let Some(line) = call.line {
            let place = format!("{}:{line}", self.script.name);
            self.shared.ctx.called_at(place);
        }
        let reads = verbs::reads(&self.shared, &call);
        let made = verbs::call(&self.script, &self.shared, call.name, call.args);
        let (waits, ended) = match made {
            Ok(waits) => (waits, None),
            Err(e) => (Waits::Message, Some(Err(e))),
        };
        let mut waiting = Waiting {
            id: call.id,
            reads,
            waits,
            ended,
        };
        if waiting.ended.is_none()
            && let Poll::Ready(ended) = waiting.waits.poll(&self.shared, cx)
        {
            waiting.ended = Some(ended);
        }
        self.waiting.push(waiting);
    }

    /// The first call answered. What the script does with an event comes before the code that goes on:
    /// its handlers take a message, then its conditions are asked again.
    fn answered(&mut self, cx: &mut Task<'_>) -> Option<(Waiting, Result<Value>)> {
        let first: [fn(&Waits) -> bool; 2] = [
            |waits| matches!(waits, Waits::Message),
            |waits| matches!(waits, Waits::Heard(_)),
        ];
        for is in first {
            let found = (self.waiting.iter()).position(|w| is(&w.waits) && w.ended.is_none());
            if let Some(i) = found
                && let Poll::Ready(ended) = self.waiting[i].waits.poll(&self.shared, cx)
            {
                return Some((self.waiting.remove(i), ended));
            }
        }
        for i in 0..self.waiting.len() {
            let one = &mut self.waiting[i];
            let ended =
                (one.ended.take()).map_or_else(|| one.waits.poll(&self.shared, cx), Poll::Ready);
            if let Poll::Ready(ended) = ended {
                return Some((self.waiting.remove(i), ended));
            }
        }
        None
    }

    /// Gives the script an answer, or `Err` for one that ends its run without it.
    fn answer(&mut self, waiting: &Waiting, ended: Result<Value>) -> Result<Turn> {
        let news = self.shared.news();
        let told = match waiting.reads {
            // One that did not hold saw its timeout pass.
            true => news || matches!(ended, Ok(Value::Bool(false))),
            false => true,
        };
        let recorded = recorded(&ended, told);
        let result = match ended {
            Ok(value) => Ok(value),
            Err(e) => Err(self.shared.raised().give(e)?),
        };
        Ok(match recorded {
            true => self.running.answer(waiting.id, result),
            false => self.running.answer_within(waiting.id, result),
        })
    }

    /// Ends the run with `e`, once the sagas it leaves ended, the innermost first: a cancel undoes
    /// their steps, and a continuation keeps them.
    fn leave(&mut self, e: Error) {
        self.waiting.clear();
        let undoes = matches!(e, Error::Cancelled(_));
        let sagas = match undoes || matches!(e, Error::ContinuedAsNew(_)) {
            true => std::mem::take(&mut self.shared.state().sagas),
            false => BTreeMap::new(),
        };
        self.leaving = Some(Box::pin(async move {
            let mut e = e;
            for (around, scoped) in sagas.into_values().rev() {
                // An undo that failed says more than the cancel.
                if let Err(undone) = around.end_saga(&scoped, undoes).await {
                    e = undone;
                }
            }
            Err(e)
        }));
    }
}

impl Waits {
    fn poll(&mut self, shared: &Shared, cx: &mut Task<'_>) -> Poll<Result<Value>> {
        match self {
            Self::Verb(verb) => verb.as_mut().poll(cx),
            Self::Message => match shared.state().messages.pop_front() {
                Some(message) => Poll::Ready(Ok(message)),
                None => Poll::Pending,
            },
            Self::Heard(before) => match shared.ctx.heard() != *before {
                true => Poll::Ready(Ok(Value::Null)),
                false => Poll::Pending,
            },
        }
    }
}

impl Future for Drive {
    type Output = Result<Value>;

    fn poll(self: Pin<&mut Self>, cx: &mut Task<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if let Some(leaving) = &mut this.leaving {
                return leaving.as_mut().poll(cx);
            }
            if let Some(turn) = this.turn.take()
                && let Some(ended) = this.take(turn, cx)
            {
                return Poll::Ready(ended);
            }
            let Some((waiting, ended)) = this.answered(cx) else {
                // What a verb above heard may answer a call asked before it.
                let handles = (this.waiting.iter()).any(|w| matches!(w.waits, Waits::Message));
                match handles && !this.shared.state().messages.is_empty() {
                    true => continue,
                    false => return Poll::Pending,
                }
            };
            match this.answer(&waiting, ended) {
                Ok(turn) => this.turn = Some(turn),
                Err(e) => this.leave(e),
            }
        }
    }
}
