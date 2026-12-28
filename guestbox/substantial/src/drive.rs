//! A replay of a script: its turns, and the verbs it waits for.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context as Task, Poll};

use futures_util::future::BoxFuture;
use guestbox::{Call, End, Running, Turn};
use serde_json::{Value, json};
use substantial::{Child, Context, Error, Result};

use crate::failures::{Raised, stopped};
use crate::loops::Loop;
use crate::verbs::bodies::Next;
use crate::{Script, verbs};

/// What the verbs that answer at once, called inside a turn, share with the drive.
pub(crate) struct Shared {
    pub(crate) ctx: Context,
    pub(crate) raised: Mutex<Raised>,
    pub(crate) state: Mutex<State>,
}

#[derive(Default)]
pub(crate) struct State {
    /// The conditions of `wait_until` that the script says hold.
    pub(crate) held: HashSet<u64>,
    /// The messages that its handlers have not taken, each `{ binding, name, value }`.
    pub(crate) messages: VecDeque<Value>,
    /// How many times the script bound handlers.
    pub(crate) bindings: u64,
    /// The loops and the sagas under way, by the key the script gives each.
    pub(crate) loops: HashMap<u64, Loop<Next>>,
    pub(crate) sagas: BTreeMap<u64, Context>,
    /// The children the script has a handle of, by their chain.
    pub(crate) children: HashMap<String, Arc<Child<Value>>>,
    /// The chains whose end the script saw.
    pub(crate) seen: HashSet<String>,
    /// Whether the run recorded or consumed something since the script was last given new time.
    pub(crate) news: bool,
}

impl Shared {
    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("never poisoned")
    }

    pub(crate) fn raised(&self) -> MutexGuard<'_, Raised> {
        self.raised.lock().expect("never poisoned")
    }

    /// Keeps the handle of `child`, and gives its chain, by which the script names it.
    pub(crate) fn keeps(&self, child: Child<Value>) -> Value {
        let chain = child.chain().to_owned();
        self.state().children.insert(chain.clone(), Arc::new(child));
        chain.into()
    }

    /// Whether a child ended since this was last asked, for the script to ask its conditions again.
    /// The host polls a replay after each end it hears.
    fn heard(&self) -> bool {
        let children: Vec<_> = self.state().children.values().cloned().collect();
        let ended = children.iter().filter(|child| child.done());
        let ended: Vec<String> = ended
            .map(|child| format!("ended {}", child.chain()))
            .collect();
        let mut state = self.state();
        // Each is noted, not the first alone.
        (ended.into_iter())
            .filter(|one| state.seen.insert(one.clone()))
            .count()
            > 0
    }

    pub(crate) fn child(&self, chain: &str) -> Result<Arc<Child<Value>>> {
        let known = self.state().children.get(chain).cloned();
        known.ok_or_else(|| Error::InvalidArgument(format!("no child {chain:?} is known here")))
    }

    /// The context of the saga `key`, the run's own without one.
    pub(crate) fn context(&self, key: Option<u64>) -> Result<Context> {
        let Some(key) = key else {
            return Ok(self.ctx.clone());
        };
        let found = self.state().sagas.get(&key).cloned();
        found.ok_or_else(|| Error::InvalidArgument("the saga has ended".into()))
    }
}

/// What the script waits for in one call.
pub(crate) enum Waits {
    Verb(BoxFuture<'static, Result<Value>>),
    Message,
    /// The end of a child.
    Heard,
    /// The next turn of the loop of this key, or its end.
    Loop(u64),
}

struct Waiting {
    id: u32,
    /// Whether an answer may come with nothing recorded.
    reads: bool,
    waits: Waits,
    /// Its answer, where it came as the call was made.
    ended: Option<Result<Value>>,
}

pub(crate) struct Drive {
    script: Script,
    shared: Arc<Shared>,
    running: Running,
    turn: Option<Turn>,
    waiting: Vec<Waiting>,
    /// The error the run ends with once the undos of its open sagas ran.
    ending: Option<Error>,
}

impl Drive {
    pub(crate) fn start(script: &Script, ctx: Context, input: &Value) -> Result<Self> {
        let shared = Arc::new(Shared {
            ctx,
            raised: Mutex::default(),
            state: Mutex::default(),
        });
        let kit = &script.kit;
        let steps = kit.steps.keys().map(|name| format!("step:{name}"));
        let calls: Vec<String> = verbs::CALLS
            .iter()
            .map(|&s| s.to_owned())
            .chain(steps)
            .collect();
        let calls: Vec<&str> = calls.iter().map(String::as_str).collect();
        let given = guestbox::Script {
            name: &script.file,
            source: &script.source,
            input,
            calls: &calls,
            modules: (kit.modules.iter())
                .map(|(name, source)| (name.as_str(), &**source))
                .collect(),
        };
        let world = verbs::functions::at_once(kit, &shared);
        let started = kit.guest.start(&given, kit.limits, world);
        let (running, turn) = started.map_err(|e| Error::ConfigError(e.to_string()))?;
        Ok(Self {
            script: script.clone(),
            shared,
            running,
            turn: Some(turn),
            waiting: Vec::new(),
            ending: None,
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
        Some(match turn.end? {
            End::Done(value) => Ok(value),
            End::Failed { error, .. } => Err(self.shared.raised().left(&self.script.file, error)),
            End::Stopped(bound) => Err(stopped(&self.script.file, &bound)),
        })
    }

    /// Makes a call, asked once at once, so that the core hears it now, in the order of the script.
    fn make(&mut self, call: Call, cx: &mut Task<'_>) {
        let reads = verbs::reads(&self.shared, &call);
        let (waits, ended) = match verbs::call(&self.script.kit, &self.shared, call.name, call.args)
        {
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

    /// The first call answered, a message before all others: its handler comes before the code that
    /// goes on.
    fn answered(&mut self, cx: &mut Task<'_>) -> Option<(Waiting, Result<Value>)> {
        let message = |w: &Waiting| matches!(w.waits, Waits::Message) && w.ended.is_none();
        if let Some(i) = self.waiting.iter().position(message)
            && let Poll::Ready(ended) = Waits::Message.poll(&self.shared, cx)
        {
            return Some((self.waiting.remove(i), ended));
        }
        for i in 0..self.waiting.len() {
            let one = &mut self.waiting[i];
            let ended = one
                .ended
                .take()
                .map_or_else(|| one.waits.poll(&self.shared, cx), Poll::Ready);
            if let Poll::Ready(ended) = ended {
                return Some((self.waiting.remove(i), ended));
            }
        }
        None
    }

    fn answer(
        &mut self,
        waiting: &Waiting,
        ended: Result<Value>,
    ) -> std::result::Result<Turn, Error> {
        let recorded = verbs::recorded(&self.shared, waiting.reads, &ended);
        let result = match ended {
            Ok(value) => Ok(value),
            Err(e) => Err(self.shared.raised().give(e)?),
        };
        Ok(match recorded {
            true => self.running.answer(waiting.id, result),
            false => self.running.answer_within(waiting.id, result),
        })
    }

    /// Ends the run with `e`, a cancel after the undos of the sagas it leaves.
    fn leave(&mut self, e: Error) {
        self.waiting.clear();
        if let Error::Cancelled(reason) = &e {
            let mut state = self.shared.state();
            let open: Vec<u64> = state.sagas.keys().copied().collect();
            for key in open {
                if let Some(saga) = state.loops.get_mut(&key) {
                    saga.answer(Next::Failed(Error::Cancelled(reason.clone())));
                }
            }
        }
        self.ending = Some(e);
    }

    /// Runs the sagas left open to their end, the innermost first.
    fn poll_undone(&mut self, cx: &mut Task<'_>) -> Poll<Result<Value>> {
        loop {
            let mut state = self.shared.state();
            let Some((&key, _)) = state.sagas.last_key_value() else {
                break;
            };
            let Some(mut saga) = state.loops.remove(&key) else {
                state.sagas.remove(&key);
                continue;
            };
            drop(state);
            let ended = match matches!(self.ending, Some(Error::Cancelled(_))) {
                true => saga.poll_turn(cx),
                false => Poll::Ready(Ok(json!(null))),
            };
            let mut state = self.shared.state();
            match ended {
                Poll::Pending => {
                    state.loops.insert(key, saga);
                    return Poll::Pending;
                }
                // An undo that failed says more than the cancel.
                Poll::Ready(Err(e @ Error::UndoFailed { .. })) => self.ending = Some(e),
                Poll::Ready(_) => {}
            }
            state.sagas.remove(&key);
        }
        Poll::Ready(Err(self.ending.take().expect("set as the run ends")))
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
            Self::Heard => match shared.heard() {
                true => Poll::Ready(Ok(Value::Null)),
                false => Poll::Pending,
            },
            Self::Loop(key) => {
                // Out of the shared state meanwhile: its verb takes the state's lock too.
                let Some(mut turns) = shared.state().loops.remove(key) else {
                    return Poll::Ready(Err(Error::InvalidArgument("the loop has ended".into())));
                };
                let turn = turns.poll_turn(cx);
                if !turns.is_over() {
                    shared.state().loops.insert(*key, turns);
                }
                turn
            }
        }
    }
}

impl Future for Drive {
    type Output = Result<Value>;

    fn poll(self: Pin<&mut Self>, cx: &mut Task<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if this.ending.is_some() {
                return this.poll_undone(cx);
            }
            if let Some(turn) = this.turn.take()
                && let Some(ended) = this.take(turn, cx)
            {
                return Poll::Ready(ended);
            }
            let Some((waiting, ended)) = this.answered(cx) else {
                // What a verb above heard may answer a call asked before it.
                let handles = this
                    .waiting
                    .iter()
                    .any(|w| matches!(w.waits, Waits::Message));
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
