//! The agent loop of a worker: the agent machine of I-23 driven against a store, and how it
//! starts.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::FutureExt;

use super::Wakes;
use super::replay::{Host, ToReplay};
use super::replays::Replays;
use crate::client::Held;
use crate::clock::{Clock, Inbox, Ready, Task, Tasks};
use crate::core::{AgentMachine, Core};
use crate::cost::Prices;
use crate::error::{Error, Result};
use crate::observe::{self, Metering, Observed};
use crate::proto::boundary::v1::{self as b, ErrorKind, agent_command::Command, replay_end};
use crate::proto::layout::v1 as layout;
use crate::settings::{Settings, retention_proto};
use crate::store::{self, Store};
use crate::time::millis;
use crate::workflow::Workflows;

/// What the agent loop of a worker waits on: store answers, replays, and the process.
pub(crate) enum Event {
    Feed(u64, b::OpResult),
    Commit(String, Box<b::Commit>),
    Claim(String),
    /// A replay's end; `true` when its code stays paused for a resume or a release.
    Ended(String, replay_end::End, bool),
    /// A full scan.
    Wake,
    /// A scan of this workflow's due entries alone.
    WakeWorkflow(String),
    /// Starts no new replay, and stops those still running after this grace.
    Shutdown(Duration),
    /// Serves the entries due by this time, in ms, then stops.
    Drain(i64),
    /// A store operation or an observer panicked, a bug that kills the worker.
    Panicked(String),
    Started {
        run: String,
        head: Vec<u8>,
        etag: String,
    },
    Unreserve(String),
}

/// What a worker's death is told to: the waits in progress of its `Substantial`.
pub(crate) type OnDeath = Arc<dyn Fn(&Error) + Send + Sync>;

/// Told the head of each run whose end a worker wrote.
pub(crate) type Ends = tokio::sync::broadcast::Sender<String>;

/// The side of a running agent loop that the process talks to.
pub(crate) struct Agent {
    events: Arc<Inbox<Event>>,
    wake_pending: AtomicBool,
    /// The loop's machine, which a start of this process asks for a lease at once: in a
    /// `testing::Env`, the loop runs only while the environment settles.
    machine: Arc<AgentMachine>,
    /// Until the loop returns, after which no reservation is answered.
    looping: AtomicBool,
    /// The runs due that a drain left alone, each held by another worker, until it replays one.
    held: Mutex<BTreeMap<String, Held>>,
    /// Once its loop answered a scan or began a replay, after which a death of the loop restarts
    /// it.
    served: AtomicBool,
}

impl Agent {
    /// Wakes the agent at once for a full scan.
    pub(crate) fn wake(&self) {
        if !self.wake_pending.swap(true, Ordering::SeqCst) {
            self.events.push(Event::Wake);
        }
    }

    /// Wakes the agent at once on `workflow`, as after a start or a send from this process.
    pub(crate) fn wake_workflow(&self, workflow: &str) {
        self.events.push(Event::WakeWorkflow(workflow.to_owned()));
    }

    pub(crate) fn shutdown(&self, grace: Duration) {
        self.events.push(Event::Shutdown(grace));
    }

    pub(crate) fn drain(&self, until: i64) {
        self.events.push(Event::Drain(until));
    }

    fn held(&self) -> MutexGuard<'_, BTreeMap<String, Held>> {
        self.held.lock().expect("never panics while locked")
    }

    /// The lease a start of this process creates the run's head with, none when the agent does
    /// not take the run at once or its loop returned.
    pub(crate) fn reserve(
        &self,
        run: &str,
        workflow: &str,
        version: Option<u32>,
        now: layout::Time,
    ) -> Result<Option<layout::Lease>> {
        if !self.looping.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let (run, workflow) = (run.to_owned(), workflow.to_owned());
        self.machine.reserve(run, workflow, version, now)
    }

    pub(crate) fn started(&self, run: &str, head: Vec<u8>, etag: String) {
        self.events.push(Event::Started {
            run: run.to_owned(),
            head,
            etag,
        });
    }

    pub(crate) fn unreserve(&self, run: &str) {
        self.events.push(Event::Unreserve(run.to_owned()));
    }

    #[cfg(feature = "testing")]
    pub(crate) fn idle(&self) -> bool {
        self.events.is_empty()
    }
}

/// The agent of a worker's current loop, which a restart replaces, with the shutdown and the
/// drain asked of the worker, which must reach the loop that runs.
pub(crate) struct Relay(Mutex<Current>);

struct Current {
    agent: Arc<Agent>,
    id: String,
    shutdown: bool,
    drain: Option<i64>,
}

impl Relay {
    fn lock(&self) -> MutexGuard<'_, Current> {
        self.0.lock().expect("never panics while locked")
    }

    fn agent(&self) -> Arc<Agent> {
        self.lock().agent.clone()
    }

    fn id(&self) -> String {
        self.lock().id.clone()
    }

    fn shutdown(&self, grace: Duration) {
        let mut current = self.lock();
        current.shutdown = true;
        current.agent.shutdown(grace);
    }

    fn drain(&self, until: i64) {
        let mut current = self.lock();
        current.drain = Some(until);
        current.agent.drain(until);
    }

    /// Puts the agent of a new loop under `id` in place of the dead one's, whose id it returns;
    /// none once a shutdown was asked.
    fn replace(&self, agent: &Arc<Agent>, id: String) -> Option<String> {
        let mut current = self.lock();
        if current.shutdown {
            return None;
        }
        if let Some(until) = current.drain {
            agent.drain(until);
        }
        current.agent = agent.clone();
        Some(std::mem::replace(&mut current.id, id))
    }
}

impl Wakes for Relay {
    fn wake(&self) {
        self.agent().wake();
    }

    fn wake_workflow(&self, workflow: &str) {
        self.agent().wake_workflow(workflow);
    }

    fn reserve(
        &self,
        run: &str,
        workflow: &str,
        version: Option<u32>,
        now: layout::Time,
    ) -> Result<Option<layout::Lease>> {
        self.agent().reserve(run, workflow, version, now)
    }

    // A start that the dead loop reserved tells the new one, which ignores a run it did not
    // reserve: the lease of the dead loop's id lapses, and the run is taken over as after a crash.
    fn started(&self, run: &str, head: Vec<u8>, etag: String) {
        self.agent().started(run, head, etag);
    }

    fn unreserve(&self, run: &str) {
        self.agent().unreserve(run);
    }
}

/// A worker's agent loops on their task: one, and one more at each restart.
pub(crate) struct Running {
    pub(crate) relay: Arc<Relay>,
    pub(crate) task: Task<Result<()>>,
    /// The worker's `shutdown_grace`.
    pub(super) grace: Duration,
    clock: Clock,
}

impl Running {
    #[cfg(feature = "testing")]
    pub(crate) fn agent(&self) -> Arc<Agent> {
        self.relay.agent()
    }

    /// The id its current loop writes in its leases.
    pub(crate) fn id(&self) -> String {
        self.relay.id()
    }

    pub(crate) async fn shutdown(&self, grace: Duration) -> Result<()> {
        self.relay.shutdown(grace);
        self.task.returned().await;
        self.ended()
    }

    /// Asks the agent to drain within `within` of now, without waiting for it.
    pub(crate) fn drain(&self, within: Duration) -> i64 {
        // § cjtegwkna@t16z6
        let until = self.clock.now().ms + i64::try_from(millis(within)).expect("ms fit in i64");
        self.relay.drain(until);
        until
    }

    /// The runs due that its current loop left to the workers that hold them.
    pub(crate) fn held(&self) -> Vec<Held> {
        self.relay.agent().held().values().cloned().collect()
    }

    pub(crate) fn ended(&self) -> Result<()> {
        // § cjtegwkna.a@6gz49
        self.task.with(|ended| match ended {
            Some(Ok(())) => Ok(()),
            Some(Err(e)) => Err(e.again()),
            None => Err(Error::Protocol("the worker task did not return".into())),
        })
    }

    pub(crate) fn is_alive(&self) -> bool {
        // § pgv9r1j12.a@5zn2m
        !self.task.is_finished()
    }

    pub(crate) fn error(&self) -> Option<Error> {
        // § pgv9r1j12.a@nsrzt
        self.task
            .with(|ended| ended.and_then(|e| e.as_ref().err()).map(Error::again))
    }
}

/// A dropped worker leaves as on `shutdown`: its loop runs on a task of its own, which nothing
/// else would stop.
impl Drop for Running {
    fn drop(&mut self) {
        // § dh7y75pvn.c@cekz2
        if !self.task.is_finished() {
            self.relay.shutdown(self.grace);
        }
    }
}

/// What starts an agent loop.
pub(crate) struct Launch<'a> {
    pub(crate) store: Arc<dyn Store>,
    pub(crate) workflows: &'a Workflows,
    pub(crate) settings: &'a Settings,
    pub(crate) died: OnDeath,
    pub(crate) ends: Ends,
    pub(crate) clock: Clock,
    pub(crate) id: String,
    /// The core's seed, each replay's derived from it.
    pub(crate) seed: Vec<u8>,
    /// The `Substantial`'s prices and observer; `store` is observed already.
    pub(crate) metering: Metering,
    /// Whether a loop that dies once it served is followed by a new one.
    pub(crate) restart: bool,
}

impl Launch<'_> {
    /// Starts the agent loop on a task of the clock, on the current tokio runtime; the store is
    /// scoped to the namespace, so the key prefix is empty.
    pub(crate) fn start(self) -> Result<Running> {
        // A linger the config cannot carry, past u64 milliseconds or with a fraction of one, is
        // refused here rather than truncated.
        // § one q6qn4p3r6@ac4m5
        for (name, _) in self.workflows.keys() {
            if let Some(d) = self.workflows.linger(name)
                && (u64::try_from(d.as_millis()).is_err() || d.subsec_nanos() % 1_000_000 != 0)
            {
                return Err(Error::ConfigError(format!(
                    "workflow {name:?} lingers {d:?}, not whole milliseconds within u64"
                )));
            }
        }
        // § q6qn4p3r6.b@grbzd
        let lingers = self.workflows.keys().find(|(name, _)| {
            !self
                .workflows
                .linger(name)
                .unwrap_or(self.settings.linger)
                .is_zero()
        });
        if let Some((name, _)) = lingers.filter(|_| self.settings.lingering == 0) {
            return Err(Error::ConfigError(format!(
                "workflow {name:?} lingers, and lingering is 0"
            )));
        }
        // § end q6qn4p3r6.b
        let build = Build {
            store: self.store.clone(),
            workflows: self.workflows.clone(),
            settings: self.settings.clone(),
            clock: self.clock.clone(),
            metering: self.metering,
            ends: self.ends,
        };
        let mut looped = build.agent_loop(&self.id, self.seed)?;
        let relay = Arc::new(Relay(Mutex::new(Current {
            agent: looped.agent.clone(),
            id: self.id.clone(),
            shutdown: false,
            drain: None,
        })));
        // § cfdckf61n.c@5re15
        let mut retentions: Vec<u32> = self.workflows.retentions().collect();
        retentions.push(self.settings.retention);
        // A `create` or `open` a crash stops halfway leaves its probe keys, `probe/<id>/`, which
        // only their expiry of 1 day removes.
        retentions.push(1);
        let (store, died, restart) = (self.store, self.died.clone(), self.restart);
        let supervised = relay.clone();
        let looped = async move {
            // Before it serves anything: a run written with a retention no rule expires would
            // never be removed.
            store.check_expiry(&retentions).await?;
            // § end cfdckf61n.c
            loop {
                let agent = looped.agent.clone();
                let Err(e) = AssertUnwindSafe(looped.run())
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|panic| Err(Error::Protocol(panicked(&*panic))))
                else {
                    return Ok(());
                };
                if !restart || !agent.served.load(Ordering::SeqCst) {
                    // § pgv9r1j12.d@nf3gg
                    return Err(e);
                }
                match build.restart(&supervised, &died, &e)? {
                    Some(next) => looped = next,
                    None => return Err(e),
                }
            }
        };
        // Told once the task has its value, so that the waits it fails see a worker not alive.
        let (dead, died) = (relay.clone(), self.died);
        let ended = move |ended: &Result<()>| {
            if let Err(e) = ended {
                death(&died, &dead.id(), e);
            }
        };
        let task = self
            .clock
            .spawn_then(format_args!("worker {}", self.id), looped, ended);
        Ok(Running {
            relay,
            task,
            grace: self.settings.shutdown_grace,
            clock: self.clock,
        })
    }
}

fn death(died: &OnDeath, id: &str, e: &Error) {
    // § pgv9r1j12@vw87b
    tracing::error!(worker = id, "worker died: {e}");
    died(e);
}

/// What builds an agent loop: the first, and one at each restart.
struct Build {
    store: Arc<dyn Store>,
    workflows: Workflows,
    settings: Settings,
    clock: Clock,
    metering: Metering,
    ends: Ends,
}

impl Build {
    fn agent_loop(&self, id: &str, seed: Vec<u8>) -> Result<AgentLoop> {
        let config = agent_config(
            id,
            &self.workflows,
            self.store.capabilities().wait,
            &self.settings,
            seed,
            self.metering.prices.as_ref(),
        );
        let core = Core::new()?;
        // The config is the worker's: one the core refuses, such as prices in a currency outside
        // ISO 4217, is a ConfigError where the worker starts.
        let machine = AgentMachine::new(&core, &config).map_err(|e| match e {
            Error::Core {
                kind: ErrorKind::Invalid,
                message,
            } => Error::ConfigError(message),
            other => other,
        })?;
        let machine = Arc::new(machine);
        let agent = Arc::new(Agent {
            events: Arc::default(),
            wake_pending: AtomicBool::new(false),
            held: Mutex::default(),
            machine: machine.clone(),
            looping: AtomicBool::new(false),
            served: AtomicBool::new(false),
        });
        let host = Host {
            core,
            store: self.store.clone(),
            clock: self.clock.clone(),
            metering: self.metering.clone(),
        };
        let replays = Replays::new(
            host,
            self.workflows.clone(),
            self.settings.step_timeout,
            agent.events.clone(),
        );
        Ok(AgentLoop {
            machine,
            store: self.store.clone(),
            replays,
            clock: self.clock.clone(),
            agent,
            metering: self.metering.clone(),
            ends: self.ends.clone(),
        })
    }

    /// A new loop in place of the dead one, under a new id, as a step_blocking thread of the dead
    /// loop may still run; none once a shutdown was asked.
    fn restart(&self, relay: &Relay, died: &OnDeath, e: &Error) -> Result<Option<AgentLoop>> {
        // § pgv9r1j12.c@pqjwn
        let id = hex::encode(rand::random::<[u8; 8]>());
        let looped = self
            .agent_loop(&id, os_seed())
            .inspect_err(|_| death(died, &relay.id(), e))?;
        let Some(dead) = relay.replace(&looped.agent, id) else {
            return Ok(None);
        };
        death(died, &dead, e);
        Ok(Some(looped))
    }
}

pub(crate) fn panicked(panic: &(dyn std::any::Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a panic without a message");
    format!("the worker panicked: {message}")
}

/// How many times the core reissues an operation that still failed after the adapter's own
/// retries, which `store_retry` sets at open (I-26).
const OP_RETRIES: u32 = 5;

/// The 256 bits the core seeds its random and uuid from, from the OS CSPRNG.
pub(super) fn os_seed() -> Vec<u8> {
    // § gpzydmca3.c@qdcyy
    use rand::TryRng;
    let mut seed = vec![0; 32];
    rand::rngs::SysRng
        .try_fill_bytes(&mut seed)
        .expect("the OS CSPRNG");
    seed
}

fn agent_config(
    id: &str,
    workflows: &Workflows,
    store_waits: bool,
    s: &Settings,
    seed: Vec<u8>,
    prices: Option<&Prices>,
) -> b::AgentConfig {
    let mut served: BTreeMap<&str, b::Served> = BTreeMap::new();
    for (name, version) in workflows.keys() {
        let s = served.entry(name).or_insert_with(|| b::Served {
            name: name.to_owned(),
            versions: Vec::new(),
            unversioned: Some(false),
            retention: workflows.retention(name).map(retention_proto),
            // § one q6qn4p3r6.a@jegw6
            linger_ms: Some(millis(workflows.linger(name).unwrap_or(s.linger))),
        });
        match version {
            Some(v) => s.versions.push(v),
            None => s.unversioned = Some(true),
        }
    }
    let served = served
        .into_values()
        .map(|mut s| {
            s.versions.sort_unstable();
            s
        })
        .collect();
    b::AgentConfig {
        prefix: String::new(),
        worker: id.to_owned(),
        workflows: served,
        concurrency: s.concurrency,
        claim_ttl_ms: millis(s.claim_ttl),
        claim_skew_ms: millis(s.claim_skew),
        max_idle_ms: millis(s.max_idle),
        due_page: s.due_page,
        due_pages: s.due_pages,
        op_retries: OP_RETRIES,
        seed,
        store_waits,
        wait_seconds: s.wait.as_secs() as u32,
        blocked_initial_ms: millis(s.blocked_initial),
        blocked_max_ms: millis(s.blocked_max),
        blocked_multiplier: s.blocked_multiplier,
        lingering: Some(s.lingering),
        settings: Some(run_settings(s, prices)),
    }
}

/// The settings of the run machines of a worker.
pub(super) fn run_settings(s: &Settings, prices: Option<&Prices>) -> b::RunSettings {
    b::RunSettings {
        commit_every_ms: millis(s.commit_every),
        continue_as_new_after_segments: s.continue_as_new_after.segments,
        continue_as_new_after_bytes: s.continue_as_new_after.bytes,
        dedup_window_ms: millis(s.dedup_window),
        retention: Some(retention_proto(s.retention)),
        prices: prices.map(Prices::to_proto),
        max_history_bytes: s.limits.history_bytes,
        max_history_events: s.limits.history_events,
        max_replay_inbox: s.limits.replay_inbox,
        max_seen: s.limits.seen,
        history_warn_percent: s.limits.warn_percent,
    }
}

fn time(t: Option<layout::Time>) -> chrono::DateTime<chrono::Utc> {
    let ms = t.map_or(0, |t| t.ms);
    chrono::DateTime::from_timestamp_millis(ms).expect("a time in chrono's range")
}

fn rfc3339(t: &chrono::DateTime<chrono::Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Marks the loop returned when dropped, however it returns.
struct Looping(Arc<Agent>);

impl Drop for Looping {
    fn drop(&mut self) {
        self.0.looping.store(false, Ordering::SeqCst);
    }
}

struct AgentLoop {
    machine: Arc<AgentMachine>,
    store: Arc<dyn Store>,
    replays: Replays,
    clock: Clock,
    agent: Arc<Agent>,
    metering: Metering,
    ends: Ends,
}

impl AgentLoop {
    async fn run(mut self) -> Result<()> {
        // A start reserves only while the loop runs: in a `testing::Env`, while it settles.
        self.agent.looping.store(true, Ordering::SeqCst);
        let _looping = Looping(self.agent.clone());
        // Aborted when the loop ends, as their answers have no one to go to.
        let mut ops = Tasks::default();
        let events = self.agent.events.clone();
        let signal: Arc<dyn Ready> = events.clone();
        let (mut grace, mut grace_ends): (i64, Option<i64>) = (0, None);
        loop {
            match self.machine.next(self.clock.now())? {
                Command::Store(b::agent_command::Store { id, op }) => {
                    // § pgv9r1j12.b@zbkkx
                    let (store, events) = (self.store.clone(), events.clone());
                    let ends = self.ends.clone();
                    let op =
                        op.ok_or_else(|| Error::Protocol("store command without op".into()))?;
                    // Only an end's write carries an expiry; the wait reads the end from the store.
                    let end = match &op.op {
                        Some(b::store_op::Op::Cas(c)) if c.expiry_days.is_some() => {
                            Some(c.key.clone())
                        }
                        _ => None,
                    };
                    ops.push(self.clock.spawn(format_args!("store op"), async move {
                        let performed = AssertUnwindSafe(store::perform(&*store, op));
                        events.push(match performed.catch_unwind().await {
                            Ok(result) => {
                                let written =
                                    matches!(result.result, Some(b::op_result::Result::Written(_)));
                                if let Some(key) = end.filter(|_| written) {
                                    // No receiver, no wait in progress.
                                    let _ = ends.send(key);
                                }
                                Event::Feed(id, result)
                            }
                            Err(panic) => Event::Panicked(panicked(&*panic)),
                        });
                    }));
                }
                Command::Replay(b::agent_command::Replay { run, input, due_at }) => {
                    let input = input
                        .ok_or_else(|| Error::Protocol(format!("replay of {run} without input")))?;
                    self.agent.held().remove(&run);
                    self.replays.spawn(run, input, due_at);
                    self.agent.served.store(true, Ordering::SeqCst);
                }
                Command::Committed(c) => self.replays.tell(
                    &c.run,
                    ToReplay::Committed {
                        n: c.n,
                        won: c.won,
                        inbox: c.inbox,
                        cost: c.cost.map(Box::new),
                        linger: c.linger,
                    },
                ),
                Command::Arrived(a) => self.replays.arrived(&a.run, a.inbox),
                Command::Resume(r) => {
                    let resume = r
                        .resume
                        .ok_or_else(|| Error::Protocol(format!("resume of {} without", r.run)))?;
                    self.replays
                        .tell(&r.run, ToReplay::Resume(Box::new(resume), r.due_at));
                }
                Command::Release(run) => self.replays.release(&run),
                Command::Held(h) => {
                    let held = Held::try_from(h)?;
                    self.agent.held().insert(held.chain.clone(), held);
                }
                Command::Scanned(s) => {
                    let scan = Observed::Scan(observe::Scan {
                        workflow: s.workflow,
                        due: s.due,
                    });
                    // After the observer: one that raises at every scan would restart the loop forever.
                    self.metering.tell(|| scan).map_err(Error::Protocol)?;
                    self.agent.served.store(true, Ordering::SeqCst);
                }
                Command::StopReplay(run) => self.replays.tell(&run, ToReplay::Stop),
                Command::Claimed(run) => self.replays.tell(&run, ToReplay::Claimed),
                Command::Skewed(skewed) => {
                    let (segment_at, now) = (time(skewed.segment_at), time(skewed.now));
                    // § yp7fv5sa7.c@ama1s
                    tracing::error!(
                        run = skewed.run,
                        current = skewed.current,
                        "run {} of chain {} left alone: this worker's clock, {}, is behind its last segment, {}, by more than claim_skew",
                        skewed.current,
                        skewed.run,
                        rfc3339(&now),
                        rfc3339(&segment_at)
                    );
                    let event = Observed::Skewed(observe::Skewed {
                        run: skewed.run,
                        current: skewed.current,
                        segment_at,
                        now,
                    });
                    self.metering.tell(|| event).map_err(Error::Protocol)?;
                    // § end yp7fv5sa7.c
                }
                Command::WaitUntil(mut at) => {
                    let past_grace = grace_ends.filter(|_| !self.replays.is_empty());
                    if let Some(ends) = past_grace {
                        let left = (ends - self.clock.elapsed()).max(0);
                        at.ms = at.ms.min(self.clock.now().ms + left);
                    }
                    if events.is_empty() {
                        self.clock
                            .wait(std::slice::from_ref(&signal), Some(at))
                            .await;
                    }
                    let Some(event) = events.pop() else {
                        if past_grace.is_some_and(|ends| self.clock.elapsed() >= ends) {
                            // § dh7y75pvn.b@5m904
                            self.replays.stop_all();
                            grace_ends = Some(self.clock.elapsed() + grace);
                        }
                        continue;
                    };
                    match event {
                        Event::Feed(id, result) => self.machine.feed(id, result)?,
                        Event::Commit(run, commit) => self.machine.commit(run, *commit)?,
                        Event::Claim(run) => self.machine.claim(run)?,
                        Event::Ended(run, end, paused) => {
                            if !paused {
                                self.replays.ended(&run);
                            }
                            self.machine.replay_ended(run, end)?;
                        }
                        Event::Wake => {
                            self.agent.wake_pending.store(false, Ordering::SeqCst);
                            self.machine.wake()?;
                        }
                        Event::WakeWorkflow(workflow) => self.machine.wake_workflow(workflow)?,
                        Event::Shutdown(g) if grace_ends.is_none() => {
                            // § dh7y75pvn@4qhbq
                            grace = i64::try_from(millis(g)).expect("a grace fits in i64 ms");
                            grace_ends = Some(self.clock.elapsed() + grace);
                            self.machine.shutdown()?;
                        }
                        Event::Shutdown(_) => {}
                        Event::Drain(until) => self.machine.drain(layout::Time { ms: until })?,
                        Event::Panicked(message) => return Err(Error::Protocol(message)),
                        Event::Started { run, head, etag } => {
                            self.machine.started(run, head, etag)?;
                        }
                        Event::Unreserve(run) => self.machine.unreserve(run)?,
                    }
                }
                Command::Stop(_) => return Ok(()),
            }
        }
    }
}
