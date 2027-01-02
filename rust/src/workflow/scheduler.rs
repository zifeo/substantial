//! The Rust scheduler of I-24: the workflow future is polled by the host, which makes the code's
//! calls in order, runs it to quiescence, and only then asks the run machine for `next`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures::future::BoxFuture;

use crate::clock::Clock;
use crate::core::RunMachine;
use crate::error::{Error, Failure, REPLAY_HINT, Result};
use crate::proto::boundary::v1::{self as b, ErrorKind, called::Called, next::Next, resolution};
use crate::proto::layout::v1::{self as layout, Time};
use crate::shared::LONGEST_MS;
use crate::workflow::failure_of;

/// One attempt of a step: its JSON value, or its failure.
pub(crate) type StepBody =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Vec<u8>, Failure>> + Send + Sync>;
/// An undo, given the value of the step it undoes, as the body of its step.
pub(crate) type Undo = Arc<dyn Fn(Option<layout::Value>) -> StepBody + Send + Sync>;
/// An undo with its step's retry, timeout in milliseconds and heartbeat timeout.
pub(crate) type UndoSpec = (Undo, Option<b::RetryPolicy>, u64, Option<Duration>);
/// What a step call runs: its attempts, their heartbeat timeout, and its undo.
pub(crate) struct StepSpec {
    pub(crate) body: StepBody,
    pub(crate) heartbeat: Option<Duration>,
    pub(crate) undo: Option<UndoSpec>,
}
pub(crate) type Handler = Box<dyn FnMut(&b::Message) -> Result<(), Failure> + Send>;
type Predicate = Box<dyn Fn() -> bool + Send>;

/// The messages of one name delivered so far and the receives of it made, for a `receive` with a
/// timeout.
#[derive(Default)]
pub(crate) struct Receives {
    pub(crate) delivered: u64,
    pub(crate) taken: u64,
    pub(crate) bound: bool,
    // Receives pending without and with a timeout: never both at once.
    pub(crate) plain: u64,
    pub(crate) timed: u64,
}

/// A step call pending: what its attempts run, its name and step key, and its attempts in all.
#[derive(Clone)]
pub(crate) struct PendingStep {
    pub(crate) body: StepBody,
    pub(crate) name: String,
    pub(crate) key: String,
    pub(crate) max_attempts: u32,
    pub(crate) heartbeat: Option<Duration>,
}

#[derive(Default)]
struct Slot {
    result: Option<Result<Option<layout::Value>>>,
    waker: Option<Waker>,
}

struct State {
    machine: RunMachine,
    slots: HashMap<u64, Slot>,
    /// The steps pending.
    steps: HashMap<u64, PendingStep>,
    /// The undos of every step call of the replay, by call.
    undos: HashMap<u64, UndoSpec>,
    /// The children whose end the core consumed, by run.
    ended: HashSet<String>,
    handlers: HashMap<String, Vec<Handler>>,
    receives: HashMap<String, Arc<Mutex<Receives>>>,
    waits: Vec<(u64, Predicate)>,
    /// A core error met by a call of the code: the replay cannot go on.
    fatal: Option<String>,
    /// A call the history does not answer: the code stops, every later call fails the same way,
    /// and the core blocks the run, recording nothing.
    diverged: Option<String>,
    /// The core ended the run itself, past a history limit: the code stops, and its end is the
    /// core's.
    core_ended: bool,
    /// A failure outside the code's reach, a handler's: the run fails with it.
    code_failure: Option<Failure>,
    /// The messages and the ends of children consumed so far.
    heard: u64,
    /// The core's details of each `StepFailed` it resolved a step with, by the failure and its
    /// cause, which the run's end carries as they are: a retry reads the failed step from them.
    step_failures: Vec<(Failure, Failure, layout::Value)>,
    /// Where a script raised the error that left it, and that error as text.
    #[cfg(feature = "script-runner")]
    raised: Option<(String, String)>,
    /// Where a script made its last call.
    #[cfg(feature = "script-runner")]
    called: Option<String>,
}

/// What the code and the replay driver share for one replay.
pub(crate) struct Shared {
    state: Mutex<State>,
    clock: Clock,
    run: String,
    /// The first run of the run's line of retries, else the run: the step keys of a retry stay
    /// those of the failed run it resumes, so that a half-done effect keeps its idempotency key.
    line: String,
    chain: String,
    input: Vec<u8>,
    /// The timeout of the steps and undos that set none: the workflow's, else the worker's.
    step_timeout: std::time::Duration,
    /// The workflow's heartbeat timeout, for the steps that set none.
    heartbeat_timeout: Option<Duration>,
    /// Whether the code runs: what it drops then it gives up, where a replay that ends drops all.
    in_code: AtomicBool,
    /// Whether the replay walked the whole recorded history, so that the code's logs are written
    /// (I-14): set from each answer of the run machine.
    live: AtomicBool,
}

impl Shared {
    pub(crate) fn new(
        machine: RunMachine,
        clock: Clock,
        run_input: &b::RunInput,
        chain: String,
        input: Vec<u8>,
        step_timeout: std::time::Duration,
        heartbeat_timeout: Option<Duration>,
    ) -> Arc<Self> {
        let run = run_input.run.clone();
        // § b1cj6wtk9.a@04gpb
        let line = (run_input.start.as_ref())
            .and_then(|start| start.line.clone())
            .unwrap_or_else(|| run.clone());
        // § end b1cj6wtk9.a
        let state = State {
            machine,
            slots: HashMap::new(),
            steps: HashMap::new(),
            undos: HashMap::new(),
            ended: HashSet::new(),
            handlers: HashMap::new(),
            receives: HashMap::new(),
            waits: Vec::new(),
            fatal: None,
            diverged: None,
            core_ended: false,
            code_failure: None,
            heard: 0,
            step_failures: Vec::new(),
            #[cfg(feature = "script-runner")]
            raised: None,
            #[cfg(feature = "script-runner")]
            called: None,
        };
        Arc::new(Self {
            state: Mutex::new(state),
            clock,
            run,
            line,
            chain,
            input,
            step_timeout,
            heartbeat_timeout,
            in_code: AtomicBool::new(false),
            live: AtomicBool::new(run_input.history.is_empty()),
        })
    }

    /// Drops what the code gave the replay, once the replay ended: the context the code holds
    /// leads to it, and a predicate or a handler that holds the context back would keep both, and
    /// the run's history, for good.
    pub(crate) fn release(&self) {
        let mut state = self.lock();
        let given = (
            std::mem::take(&mut state.waits),
            std::mem::take(&mut state.handlers),
            std::mem::take(&mut state.steps),
            std::mem::take(&mut state.undos),
        );
        // Dropped unlocked: the code's own values may call the context as they go.
        drop(state);
        drop(given);
    }

    pub(crate) fn run(&self) -> &str {
        &self.run
    }

    pub(crate) fn chain(&self) -> &str {
        &self.chain
    }

    pub(crate) fn step_timeout(&self) -> std::time::Duration {
        self.step_timeout
    }

    pub(crate) fn heartbeat_timeout(&self) -> Option<Duration> {
        self.heartbeat_timeout
    }

    pub(crate) fn live(&self) -> bool {
        self.live.load(Ordering::Relaxed)
    }

    /// The run's input, which a continuation of its loop starts the next run with.
    pub(crate) fn input(&self) -> Vec<u8> {
        self.input.clone()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the scheduler never panics while locked")
    }

    pub(crate) fn now(&self) -> Time {
        self.clock.now()
    }

    pub(crate) fn clock(&self) -> &Clock {
        &self.clock
    }

    /// Runs `code`, the code of the replay.
    pub(crate) fn run_code<T>(&self, code: impl FnOnce() -> T) -> T {
        self.in_code.store(true, Ordering::Relaxed);
        let ran = code();
        self.in_code.store(false, Ordering::Relaxed);
        ran
    }

    pub(crate) fn in_code(&self) -> bool {
        self.in_code.load(Ordering::Relaxed)
    }

    /// The code gave up the receive `call`: it takes no message anymore, and one it was given and the
    /// code did not take goes to the next.
    pub(crate) fn forget(&self, call: u64) {
        // § p6tzbmjaq.b@gf49j
        let mut state = self.lock();
        state.slots.remove(&call);
        // Of a run that diverged or ended meanwhile, nothing is given anymore.
        let _ = state.machine.call(b::call::Call::Forget(call), self.now());
        // § end p6tzbmjaq.b
    }

    /// The code gave up the poll `call`: it tries no more, and a try in flight is its last.
    fn give_up(&self, call: u64) {
        // § t8rxbacfw.c@6kymt
        let state = self.lock();
        // Of a run that diverged or ended meanwhile, nothing is tried anymore.
        let _ = state.machine.call(b::call::Call::Forget(call), self.now());
    }

    /// Makes a call of the code. `INVALID` for a call carrying the code's own names or values is
    /// the code's argument and goes back to it; one for any other call blocks the run with it, as
    /// trying again gives the same; any other core error is fatal to the replay.
    pub(crate) fn call(&self, call: b::call::Call) -> Result<Called> {
        self.call_full(call).map(|(called, _)| called)
    }

    /// As `call`, with the occurrence the core gives a step call.
    fn call_full(&self, call: b::call::Call) -> Result<(Called, Option<u64>)> {
        use b::call::Call;
        let named = matches!(
            call,
            Call::Step(_)
                | Call::Receive(_)
                | Call::Bind(_)
                | Call::Start(_)
                | Call::Child(_)
                | Call::ChildResult(_)
                | Call::ChainResult(_)
                | Call::Send(_)
                | Call::Cancel(_)
                | Call::Publish(_)
                | Call::Iterate(_)
                | Call::Patched(_)
        );
        let step = matches!(call, Call::Step(_));
        let mut state = self.lock();
        if let Some(message) = &state.diverged {
            return Err(Error::NonDeterminism(message.clone()));
        }
        if state.core_ended {
            // § vkpvtd54g.a@xyw2m
            return Err(history_too_large());
        }
        let answer =
            state
                .machine
                .call(call, self.now())
                .and_then(|a| match (a.called, a.occurrence) {
                    (None, _) => Err(Error::Protocol("an empty answer".into())),
                    (Some(Called::Pending(_)), None) if step => {
                        Err(Error::Protocol("a step without occurrence".into()))
                    }
                    (Some(called), occurrence) => Ok((called, occurrence, a.live)),
                });
        match answer {
            Ok((Called::Failed(failure), _, live)) => {
                self.live.store(live, Ordering::Relaxed);
                Err(Error::from(failure))
            }
            Ok((called, occurrence, live)) => {
                self.live.store(live, Ordering::Relaxed);
                Ok((called, occurrence))
            }
            Err(Error::Core {
                kind: ErrorKind::Invalid,
                message,
            }) => {
                if !named {
                    let refused = failure_of(&Error::InvalidArgument(message.clone()));
                    state.code_failure.get_or_insert(refused);
                }
                Err(Error::InvalidArgument(message))
            }
            Err(e @ Error::ValueTooLarge { .. }) if named => Err(e),
            Err(Error::NonDeterminism(message)) => {
                let message = format!("{message}; {REPLAY_HINT}");
                state.diverged = Some(message.clone());
                let waits = std::mem::take(&mut state.waits);
                // Dropped unlocked, as in `release`.
                drop(state);
                drop(waits);
                Err(Error::NonDeterminism(message))
            }
            Err(Error::Core {
                kind: ErrorKind::Ended,
                ..
            }) => {
                // § vkpvtd54g.a@ryaq6
                state.core_ended = true;
                let waits = std::mem::take(&mut state.waits);
                drop(state);
                drop(waits);
                Err(history_too_large())
            }
            Err(e) => {
                state.fatal.get_or_insert_with(|| e.to_string());
                Err(e)
            }
        }
    }

    /// Makes a step call: a pending one keeps its body, its undo and its step key.
    fn call_step(&self, step: b::call::Step, spec: StepSpec) -> Result<Called> {
        let name = step.name.clone();
        // A step without a retry policy has one attempt (I-6).
        let retry = step.options.as_ref().and_then(|o| o.retry.as_ref());
        let max_attempts = retry.map_or(1, |r| r.max_attempts);
        let (called, occurrence) = self.call_full(b::call::Call::Step(step))?;
        if let Called::Pending(id) = called {
            let occurrence = occurrence.expect("call_full checks that a step has its occurrence");
            // § b1cj6wtk9@a6zqa
            let key = format!("{}/{name}/{occurrence}", self.line);
            // § end b1cj6wtk9
            let mut state = self.lock();
            let pending = PendingStep {
                body: spec.body,
                name,
                key,
                max_attempts,
                heartbeat: spec.heartbeat,
            };
            state.steps.insert(id, pending);
            if let Some(undo) = spec.undo {
                state.undos.insert(id, undo);
            }
        }
        Ok(called)
    }

    pub(crate) fn child_ended(&self, run: String) {
        let mut state = self.lock();
        state.heard += 1;
        state.ended.insert(run);
    }

    #[cfg(any(feature = "script-runner", feature = "wasm-runner"))]
    pub(crate) fn heard(&self) -> u64 {
        self.lock().heard
    }

    pub(crate) fn has_ended(&self, run: &str) -> bool {
        self.lock().ended.contains(run)
    }

    pub(crate) fn undo(&self, call: u64) -> Option<UndoSpec> {
        self.lock().undos.get(&call).cloned()
    }

    pub(crate) fn fatal(&self) -> Option<String> {
        self.lock().fatal.clone()
    }

    /// Whether a call of the code diverged from the history, which blocks the run (I-5).
    pub(crate) fn diverged(&self) -> bool {
        self.lock().diverged.is_some()
    }

    /// Whether the core ended the run at a call of the code, past a limit of its history.
    pub(crate) fn core_ended(&self) -> bool {
        self.lock().core_ended
    }

    /// The `NonDeterminism` message of the call that diverged.
    pub(crate) fn divergence(&self) -> Option<String> {
        self.lock().diverged.clone()
    }

    /// Tells the core that the code stopped on the bug `f`: nothing of it runs any more.
    pub(crate) fn stop(&self, f: Failure) -> Result<()> {
        let waits = std::mem::take(&mut self.lock().waits);
        // Dropped unlocked, as in `release`.
        drop(waits);
        self.call(b::call::Call::Block(f.into())).map(drop)
    }

    pub(crate) fn fail_code(&self, f: Failure) {
        self.lock().code_failure.get_or_insert(f);
    }

    pub(crate) fn take_code_failure(&self) -> Option<Failure> {
        self.lock().code_failure.take()
    }

    /// Notes that the script calls a verb at `place`.
    #[cfg(feature = "script-runner")]
    pub(crate) fn called_at(&self, place: String) {
        self.lock().called = Some(place);
    }

    /// `message`, of a call the history does not hold, after the place of the script's last call.
    pub(crate) fn after_call(&self, message: String) -> String {
        #[cfg(feature = "script-runner")]
        if let Some(place) = &self.lock().called {
            return format!("{place}: {message}");
        }
        message
    }

    /// Notes that `error` left a script at `place`, a file and a line.
    #[cfg(feature = "script-runner")]
    pub(crate) fn raised_at(&self, error: &Error, place: String) {
        self.lock().raised = Some((error.to_string(), place));
    }

    /// `message`, of the error `error` that ends or blocks the run, after the place of the script
    /// that raised it.
    pub(crate) fn placed(&self, error: &str, message: String) -> String {
        #[cfg(feature = "script-runner")]
        if let Some((raised, place)) = &self.lock().raised
            && raised == error
        {
            return format!("{place}: {message}");
        }
        #[cfg(not(feature = "script-runner"))]
        let _ = error;
        message
    }

    pub(crate) fn add_handler(&self, name: String, handler: Handler) {
        self.lock().handlers.entry(name).or_default().push(handler);
    }

    pub(crate) fn receives(&self, name: &str) -> Arc<Mutex<Receives>> {
        (self.lock().receives.entry(name.to_owned()).or_default()).clone()
    }

    pub(crate) fn add_wait(&self, call: u64, predicate: Predicate) {
        self.lock().waits.push((call, predicate));
    }

    /// The code gave up the wait `call`, if it is one: nothing asks its predicate anymore.
    fn unwait(&self, call: u64) {
        let mut state = self.lock();
        let at = state.waits.iter().position(|(id, _)| *id == call);
        let given = at.map(|i| state.waits.remove(i));
        // Dropped unlocked, as in `release`.
        drop(state);
        drop(given);
    }

    pub(crate) fn step_body(&self, call: u64) -> Option<PendingStep> {
        self.lock().steps.get(&call).cloned()
    }

    /// Hands a message to the bound handlers of its name, in the order they were bound.
    ///
    /// Handlers run unlocked, so that one may call the context.
    /// A handler that cannot take the message fails the run.
    pub(crate) fn deliver(&self, message: &b::Message) {
        let mut handlers = self
            .lock()
            .handlers
            .remove(&message.name)
            .unwrap_or_default();
        let result = handlers.iter_mut().try_for_each(|h| h(message));
        let mut state = self.lock();
        state.heard += 1;
        let bound_meanwhile = state.handlers.remove(&message.name).unwrap_or_default();
        handlers.extend(bound_meanwhile);
        state.handlers.insert(message.name.clone(), handlers);
        if let Err(f) = result {
            state.code_failure.get_or_insert(f);
        }
    }

    /// Tells the run machine of every wait whose predicate now holds.
    pub(crate) fn evaluate_waits(&self) -> Result<()> {
        // § k3zma9hjs.a@0fk1g
        let waits = std::mem::take(&mut self.lock().waits);
        let (held, pending): (Vec<_>, Vec<_>) = waits.into_iter().partition(|(_, p)| p());
        let mut state = self.lock();
        state.waits.extend(pending);
        held.into_iter()
            .try_for_each(|(call, _)| state.machine.satisfied(call))
    }

    pub(crate) fn resolve(&self, r: b::next::Resolve) -> Result<()> {
        let mut details = None;
        let result = match r.resolution.and_then(|r| r.resolution) {
            Some(resolution::Resolution::Value(v)) => Ok(Some(v)),
            Some(resolution::Resolution::Error(f)) => {
                details = f.details.clone();
                Err(Error::from(f))
            }
            Some(resolution::Resolution::Cancelled(reason)) => Err(Error::Cancelled(reason)),
            None => {
                return Err(Error::Protocol(format!(
                    "empty resolution of call {}",
                    r.call
                )));
            }
        };
        let mut state = self.lock();
        if let (Err(Error::StepFailed { error, cause }), Some(details)) = (&result, details) {
            (state.step_failures).push((error.clone(), (**cause).clone(), details));
        }
        state.steps.remove(&r.call);
        state.waits.retain(|(call, _)| *call != r.call);
        let slot = state
            .slots
            .get_mut(&r.call)
            .ok_or_else(|| Error::Protocol(format!("resolve of unknown call {}", r.call)))?;
        slot.result = Some(result);
        if let Some(waker) = slot.waker.take() {
            waker.wake();
        }
        Ok(())
    }

    /// The core's details of the `StepFailed` it resolved a step with, `None` for one the code
    /// made itself.
    pub(crate) fn step_failure(&self, error: &Failure, cause: &Failure) -> Option<layout::Value> {
        let state = self.lock();
        (state.step_failures.iter().rev())
            .find(|(e, c, _)| e == error && c == cause)
            .map(|(_, _, details)| details.clone())
    }

    pub(crate) fn step_ended(
        &self,
        call: u64,
        attempt: u32,
        outcome: b::outcome::Outcome,
        charges: Vec<layout::Amount>,
    ) -> Result<()> {
        self.lock()
            .machine
            .step_ended(call, attempt, outcome, charges, self.now())
    }

    pub(crate) fn claimed(&self) -> Result<()> {
        self.lock().machine.claimed()
    }

    pub(crate) fn stored(&self, result: b::OpResult) -> Result<()> {
        self.lock().machine.stored(result)
    }

    pub(crate) fn arrived(&self, messages: Vec<b::InboxMessage>, cost: layout::Cost) -> Result<()> {
        self.lock().machine.arrived(messages, cost)
    }

    pub(crate) fn interrupted(&self, messages: Vec<b::InboxMessage>) -> Result<()> {
        self.lock().machine.interrupted(messages)
    }

    pub(crate) fn resume(&self, resume: b::RunResume) -> Result<()> {
        self.lock().machine.resume(resume)
    }

    pub(crate) fn next(&self) -> Result<Next> {
        let next = self.lock().machine.next(self.now())?;
        self.live.store(next.live, Ordering::Relaxed);
        next.next
            .ok_or_else(|| Error::Protocol("empty next".into()))
    }
}

/// What a call raises once the core ended the run past a limit of its history, whose details are
/// in the end it records.
fn history_too_large() -> Error {
    Error::HistoryTooLarge("the run passed a limit of its history".into())
}

/// A call of the code, made when first polled: a pending call waits for its `resolve`.
pub(crate) struct CallFuture {
    shared: Arc<Shared>,
    call: Option<b::call::Call>,
    step: Option<StepSpec>,
    pending: Option<u64>,
    /// Whether the call is a receive whose outcome the code did not take yet.
    receives: bool,
    /// Whether the call is a poll that has no answer yet.
    polls: bool,
}

impl Drop for CallFuture {
    fn drop(&mut self) {
        match self.pending {
            Some(call) if self.shared.in_code() && self.receives => self.shared.forget(call),
            Some(call) if self.shared.in_code() && self.polls => self.shared.give_up(call),
            Some(call) if self.shared.in_code() => self.shared.unwait(call),
            _ => {}
        }
    }
}

pub(crate) enum Answer {
    /// The call was answered at once.
    Called(Called),
    /// The call was pending, then resolved with this value.
    Resolved(Option<layout::Value>),
}

/// `InvalidArgument` for a call carrying a duration past `LONGEST_MS`.
fn check_durations(call: &b::call::Call) -> Result<()> {
    use b::call::Call;
    // § b60bm4szk@wa9hz
    let durations: Vec<u64> = match call {
        Call::SleepMs(ms) => vec![*ms],
        Call::Wait(w) => w.timeout_ms.into_iter().collect(),
        Call::ChainResult(r) => r.timeout_ms.into_iter().collect(),
        Call::Step(s) => (s.options.iter())
            .flat_map(|o| {
                let retry = (o.retry.iter())
                    .flat_map(|r| [r.initial_ms, r.max_ms].into_iter().chain(r.deadline_ms));
                o.timeout_ms.into_iter().chain(retry)
            })
            .collect(),
        _ => Vec::new(),
    };
    match durations.into_iter().find(|ms| *ms > LONGEST_MS) {
        Some(ms) => Err(Error::InvalidArgument(format!(
            "a duration of {ms} ms is longer than the longest, {LONGEST_MS} ms"
        ))),
        None => Ok(()),
    }
}

impl CallFuture {
    pub(crate) fn new(shared: Arc<Shared>, call: b::call::Call, step: Option<StepSpec>) -> Self {
        Self {
            shared,
            receives: matches!(call, b::call::Call::Receive(_)),
            polls: matches!(&call, b::call::Call::Step(s) if s.options.as_ref().is_some_and(|o| o.poll.is_some())),
            call: Some(call),
            step,
            pending: None,
        }
    }

    pub(crate) fn pending_call(&self) -> Option<u64> {
        self.pending
    }
}

impl Future for CallFuture {
    type Output = Result<Answer>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        if let Some(call) = self.call.take() {
            check_durations(&call)?;
            // § wv67rmrjm.a@k5nfv
            let called = match (call, self.step.take()) {
                (b::call::Call::Step(step), Some(spec)) => self.shared.call_step(step, spec)?,
                (call, None) => self.shared.call(call)?,
                (call, Some(_)) => {
                    return Poll::Ready(Err(Error::Protocol(format!("a body for {call:?}"))));
                }
            };
            match called {
                Called::Pending(id) => {
                    let slot = Slot {
                        result: None,
                        waker: Some(cx.waker().clone()),
                    };
                    self.shared.lock().slots.insert(id, slot);
                    self.pending = Some(id);
                    return Poll::Pending;
                }
                called => return Poll::Ready(Ok(Answer::Called(called))),
            }
        }
        let id = self
            .pending
            .expect("a call future polled after it completed");
        let mut state = self.shared.lock();
        let slot = state.slots.get_mut(&id).expect("a pending call has a slot");
        match slot.result.take() {
            Some(result) => {
                state.slots.remove(&id);
                drop(state);
                (self.receives, self.polls) = (false, false);
                Poll::Ready(result.map(Answer::Resolved))
            }
            None => {
                slot.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}
