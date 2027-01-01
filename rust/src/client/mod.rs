//! Creating and opening a namespace (I-16), starting runs (I-17), and the workers serving it.

mod copies;
mod entity;
pub use entity::{Entity, EntityRef, EntitySnapshot, Lifetime, entity, entity_request_id};
mod open;
mod run;
mod runs;

use std::future::IntoFuture;
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex, Weak};

use futures::future::BoxFuture;
use futures::stream::{self, BoxStream, StreamExt};
use serde::Serialize;
use tokio::sync::watch;

pub use copies::{
    Apart, ApartEvent, Change, Changes, Gap, Held, Imported, Projection, Settled, Trial,
};
pub(crate) use open::Source;
#[cfg(feature = "testing")]
pub(crate) use open::attached;
pub use open::{Create, Open};
pub use run::{HistoryEvent, ResultWait, RetryRun, Run, RunStatus, SendMessage};

pub use runs::{RunInfo, WaitingOn};

use crate::clock::Clock;
use crate::core::Core;
use crate::error::{Error, Result};
use crate::names::{check_key, check_sent_name};
use crate::observe::Metering;
use crate::plan;
use crate::proto::boundary::v1::{self as b, plan_input::Plan, plan_step::Step, started};
use crate::proto::layout::v1::{self as layout, Time};
use crate::settings::{self, Preset, Settings};
use crate::shared::cost::Budget;
use crate::store::{Object, Store};
use crate::worker::trial::trial;
use crate::worker::{Ends, OnDeath, Wakes, Worker};
use crate::workflow::schedule::{self, Cron};
use crate::workflow::{AsWorkflow, IntoWorkflows, Untyped, Workflow, input_object, json};

/// An opened namespace: the store, and the workers of this process serving it.
#[derive(Clone)]
pub struct Substantial(Arc<Inner>);

struct Inner {
    core: Core,
    store: Arc<dyn Store>,
    workers: Mutex<Vec<Weak<dyn Wakes>>>,
    /// The error of the last worker of this handle that died, which fails the waits in progress.
    died: Died,
    /// The heads whose end a worker of this handle wrote, which wakes the waits in progress.
    ends: Ends,
    /// Its prices and observer, which its workers take.
    metering: Metering,
    /// The test environment this handle belongs to, whose clock and ids it takes.
    #[cfg(feature = "testing")]
    env: Option<crate::testing::Attached>,
}

pub(crate) type Died = Arc<watch::Sender<Option<Arc<Error>>>>;

impl Substantial {
    /// Creates the namespace a URL names, or opens it if it exists.
    pub fn create(url: impl AsRef<str>) -> Create {
        Create::new(Source::Url(url.as_ref().to_owned()))
    }

    /// Opens the namespace a URL names; one that does not exist is a `LayoutError`.
    pub fn open(url: impl AsRef<str>) -> Open {
        Open::new(Source::Url(url.as_ref().to_owned()))
    }

    /// A worker serving `workflows` (one, a tuple, or a `Vec`); its preset is required.
    pub fn worker(&self, workflows: impl IntoWorkflows) -> WorkerBuilder {
        WorkerBuilder {
            sub: self.clone(),
            workflows: workflows.into_workflows(),
            preset: None,
            overrides: Vec::new(),
            shift: None,
        }
    }

    /// Starts a run of `workflow`, idempotently under `.id(..)`, a ULID when none is given.
    pub fn start<W: AsWorkflow>(&self, workflow: W, input: impl Serialize) -> StartRun<W::Output> {
        // § bxb0ygj7m@tgxqt
        let workflow = workflow.workflow();
        StartRun {
            sub: self.clone(),
            // § one evdz71nzb.a@0pmaw
            budget: workflow.budget().cloned(),
            workflow,
            input: input_object(input),
            id: None,
            message: None,
            upgrade: false,
        }
    }

    /// The live runs of `workflow`, all its versions, each once: pending, waiting on a timer or
    /// a retry backoff, overdue, or idle until a message comes. Listed a page at a time as the
    /// stream is polled; dropping the stream stops the listing.
    pub fn runs<W: AsWorkflow>(&self, workflow: W) -> BoxStream<'static, Result<RunInfo>> {
        let listing = runs::Listing::new(self.clone(), workflow.workflow().name().to_owned());
        stream::try_unfold(listing, runs::Listing::next).boxed()
    }

    /// A handle on an existing chain of `workflow`.
    pub fn run<W: AsWorkflow>(&self, _workflow: W, chain: &str) -> Run<W::Output> {
        Run::new(self.clone(), chain.to_owned())
    }

    /// Configures the schedule of the run `id` of `workflow`, whose code loops on
    /// `Context::schedule`: starts it if needed and sends it this config, applied only if
    /// `revision` is higher than its own. `None` disables it. `.backfill(n)` is how many fires
    /// missed while no worker ran fire when one does, the most recent ones, 5 unless given. A
    /// revision already applied with the same config does nothing; a higher one applied, or the
    /// same with another config, is a `ConfigError`.
    pub fn schedule<W: AsWorkflow>(
        &self,
        workflow: W,
        id: &str,
        cron: Option<Cron>,
        revision: u64,
    ) -> ScheduleRun<W::Output> {
        ScheduleRun {
            sub: self.clone(),
            workflow: workflow.workflow(),
            id: id.to_owned(),
            cron,
            revision,
            backfill: 5,
        }
    }

    fn now(&self) -> Time {
        #[cfg(feature = "testing")]
        if let Some(env) = &self.0.env {
            return env.now();
        }
        crate::time::now()
    }

    fn ulid(&self, ms: i64) -> String {
        #[cfg(feature = "testing")]
        if let Some(env) = &self.0.env {
            return env.ulid(ms);
        }
        plan::ulid(ms)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn env(&self) -> Option<&crate::testing::Attached> {
        self.0.env.as_ref()
    }

    /// In a test environment, `InvalidArgument` for a call from another tokio runtime than its own.
    fn check_runtime(&self) -> Result<()> {
        #[cfg(feature = "testing")]
        if let Some(env) = &self.0.env {
            return env.check_runtime();
        }
        Ok(())
    }

    async fn trial(&self, chain: &str, workflow: &Untyped) -> Result<Option<Trial>> {
        self.check_runtime()?;
        let settings = Settings::preset(Preset::Script, false);
        trial(&self.0.core, &*self.0.store, chain, workflow, &settings).await
    }

    async fn plan(&self, plan: Plan) -> Result<Step> {
        self.plan_reading(plan, None).await
    }

    /// `plan`, its first get of `read`'s key answered by `read`'s value.
    async fn plan_reading(&self, plan: Plan, read: Option<(String, Object)>) -> Result<Step> {
        self.check_runtime()?;
        plan::run_reading(&self.0.core, &*self.0.store, plan, read)
            .await
            .map_err(plan::caller_invalid)
    }

    /// The first worker of this process that takes the run at once, with the lease its head is
    /// created with.
    fn reserve(
        &self,
        run: &str,
        workflow: &str,
        version: Option<u32>,
        now: layout::Time,
    ) -> Result<Option<(Arc<dyn Wakes>, layout::Lease)>> {
        let workers: Vec<_> = {
            let workers = self.0.workers.lock().expect("never poisoned");
            workers.iter().filter_map(Weak::upgrade).collect()
        };
        for worker in workers {
            if let Some(lease) = worker.reserve(run, workflow, version, now)? {
                return Ok(Some((worker, lease)));
            }
        }
        Ok(None)
    }

    /// Wakes the workers of this process serving `workflow`, which then list its due entries at
    /// once instead of after `max_idle`.
    fn wake_workers(&self, workflow: &str) {
        // § c46hgkfse@504jb
        let workers = self.0.workers.lock().expect("never poisoned");
        for worker in workers.iter().filter_map(Weak::upgrade) {
            worker.wake_workflow(workflow);
        }
    }
}

fn datetime(t: &Time) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(t.ms).expect("a time in chrono's range")
}

/// A start of a run, awaited to start it.
#[must_use = "a start does nothing until awaited"]
pub struct StartRun<O> {
    sub: Substantial,
    workflow: Workflow<O>,
    input: Result<Vec<u8>>,
    id: Option<String>,
    budget: Option<Budget>,
    message: Option<Message>,
    /// `schedule`'s: the id's run under an older version is the run, not `RunExists`.
    upgrade: bool,
}

/// A message a start sends to its chain once the run is created or found: signal with start.
pub struct Message {
    name: String,
    value: Result<Vec<u8>>,
    id: Option<String>,
}

impl Message {
    pub fn new(name: &str, value: impl Serialize) -> Self {
        Self {
            name: name.to_owned(),
            value: crate::workflow::argument_json(&value, "the message's value"),
            id: None,
        }
    }

    /// Delivers the message once whatever the number of sends with this id.
    pub fn id(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }
}

impl<O> StartRun<O> {
    /// Starts the run under this id: a start with the same workflow, version, input and budget
    /// returns the same run, other ones are `RunExists`.
    pub fn id(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }

    /// The run's budget, instead of its workflow's.
    pub fn budget(mut self, budget: impl Into<Budget>) -> Self {
        self.budget = Some(budget.into());
        self
    }

    /// Sends `message` to the chain once the run is created or found, as `Run::send` would:
    /// `RunEnded` if the chain's last run ended, and nothing sent when the start is refused.
    pub fn message(mut self, message: Message) -> Self {
        self.message = Some(message);
        self
    }
}

impl<O: 'static> IntoFuture for StartRun<O> {
    type Output = Result<Run<O>>;
    type IntoFuture = BoxFuture<'static, Result<Run<O>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let input = self.input?;
            check_key("workflow name", self.workflow.name())?;
            if let Some(id) = &self.id {
                check_key("run id", id)?;
            }
            let budget = self.budget.as_ref().map(Budget::to_proto).transpose()?;
            // § cq034wpjp@barn9
            let now = self.sub.now();
            let id = self.id.unwrap_or_else(|| self.sub.ulid(now.ms));
            // § end cq034wpjp
            let message = match self.message {
                Some(m) => {
                    check_sent_name(&m.name)?;
                    if let Some(id) = &m.id {
                        check_key("message id", id)?;
                    }
                    let ord = self.sub.ulid(now.ms);
                    Some(b::StartMessage {
                        name: m.name,
                        // § one h8wg39cct.a@6qada
                        value: Some(json(m.value?)?),
                        id: m.id.unwrap_or_else(|| ord.clone()),
                        ord,
                    })
                }
                None => None,
            };
            // Encoded before the reservation: an input it refuses takes no room under `concurrency`.
            // § h8wg39cct.a@1e0xn
            let input = json(input)?;
            let (name, version) = (self.workflow.name(), self.workflow.version());
            let reserved = self.sub.reserve(&id, name, version, now)?;
            let start = b::StartPlan {
                prefix: String::new(),
                workflow: self.workflow.name().to_owned(),
                version: self.workflow.version(),
                input: Some(input),
                id: id.clone(),
                now: Some(now),
                budget,
                upgrade: self.upgrade,
                message,
                lease: reserved.as_ref().map(|(_, lease)| lease.clone()),
            };
            // § end h8wg39cct.a
            let sends = start.message.is_some();
            let planned = self.sub.plan(Plan::Start(start)).await;
            let created = match &planned {
                Ok(Step::Started(b::Started { head, .. })) => head.clone(),
                _ => None,
            };
            match (&reserved, created) {
                (Some((worker, _)), Some(head)) => worker.started(&id, head.head, head.etag),
                (Some((worker, _)), None) => worker.unreserve(&id),
                (None, _) => {}
            }
            let sent = match planned? {
                Step::Started(b::Started {
                    started: Some(outcome),
                    sent,
                    head: _,
                }) => match outcome {
                    started::Started::Created(_) | started::Started::Existing(_) => sent,
                    // § sfzkmddwj@w8yyy
                    started::Started::Versioned(v) => {
                        let running = v.version.map_or("none".into(), |v| v.to_string());
                        let new = self
                            .workflow
                            .version()
                            .map_or("none".into(), |v| v.to_string());
                        tracing::info!(
                            "schedule {id} runs version {running}: it moves to version {new} at its next boundary that upgrades"
                        );
                        sent
                    }
                    // § end sfzkmddwj
                    started::Started::RunExists(_) => return Err(Error::RunExists { id }),
                    started::Started::Failed(f) => return Err(Error::StoreError(f.message)),
                },
                other => return Err(plan::unexpected("start", other)),
            };
            // The worker that took the run replays it from its head, with no scan; a message's
            // due entry is another's, which a scan finds.
            if reserved.is_none() || sends {
                self.sub.wake_workers(self.workflow.name());
            }
            if let Some(b::Sent {
                sent: Some(outcome),
            }) = sent
            {
                run::sent_outcome(&self.sub, &id, outcome)?;
            }
            Ok(Run::new(self.sub, id))
        })
    }
}

/// A schedule's config, awaited to apply it; returns the handle on its run.
#[must_use = "a schedule is not configured until awaited"]
pub struct ScheduleRun<O> {
    sub: Substantial,
    workflow: Workflow<O>,
    id: String,
    cron: Option<Cron>,
    revision: u64,
    backfill: u64,
}

impl<O> ScheduleRun<O> {
    /// How many fires missed while no worker ran fire when one does, the most recent ones.
    pub fn backfill(mut self, backfill: u64) -> Self {
        self.backfill = backfill;
        self
    }
}

impl<O: 'static> IntoFuture for ScheduleRun<O> {
    type Output = Result<Run<O>>;
    type IntoFuture = BoxFuture<'static, Result<Run<O>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let (id, revision) = (&self.id, self.revision);
            schedule::check_config(revision, self.backfill)?;
            let wanted = schedule::config(revision, self.cron.as_ref(), self.backfill);
            let run = self.sub.run(&self.workflow, id);
            // § ey8zhz0kq.b@7mqs3
            let published: Option<serde_json::Value> = run.read(schedule::MESSAGE).await?;
            if let Some(published) = published {
                let applied: serde_json::Map<_, _> = ["revision", "cron", "tz", "backfill"]
                    .into_iter()
                    .map(|k| (k.to_owned(), published.get(k).cloned().unwrap_or_default()))
                    .collect();
                let applied = serde_json::Value::Object(applied);
                let was = applied["revision"].as_u64().ok_or_else(|| {
                    Error::Protocol(format!("schedule {id}: a published revision {applied}"))
                })?;
                if was > revision {
                    return Err(Error::ConfigError(format!(
                        "schedule {id}: revision {was} is applied already, higher than {revision}"
                    )));
                }
                if was == revision {
                    if applied == wanted {
                        return Ok(run);
                    }
                    return Err(Error::ConfigError(format!(
                        "schedule {id}: revision {revision} is applied with another config, \
                         {applied}, not {wanted}"
                    )));
                }
            }
            // § end ey8zhz0kq.b
            // § ey8zhz0kq.a@b2p72
            let mut start = self.sub.start(&self.workflow, ()).id(id);
            start.upgrade = true;
            let run = start.await?;
            let message = schedule::message_id(&wanted)?;
            run.send(schedule::MESSAGE, wanted).id(&message).await?;
            // § end ey8zhz0kq.a
            Ok(run)
        })
    }
}

/// A worker to start: its preset is required, and `set` overrides one of its settings.
#[must_use = "a worker does nothing until started or served"]
pub struct WorkerBuilder {
    sub: Substantial,
    workflows: Vec<Workflow<serde_json::Value>>,
    preset: Option<Preset>,
    overrides: Vec<Override>,
    /// Set by the tests, through `__internal::shifted`: how far ahead of the real one its clock is.
    pub(crate) shift: Option<Arc<AtomicI64>>,
}

struct Override {
    name: String,
    value: String,
    /// Set by the tests, through `__internal::set`: any setting, not only the public ones.
    internal: bool,
}

impl WorkerBuilder {
    pub fn preset(mut self, preset: Preset) -> Self {
        self.preset = Some(preset);
        self
    }

    /// Overrides the setting `name` of the preset: `concurrency`, `max_idle`, `shutdown_grace`,
    /// `claim_ttl`, `continue_as_new_after`, `step_timeout` or `retention`. Durations take a unit
    /// (`100ms`, `5s`, `10min`, `1h`, `7d`); `continue_as_new_after` is `segments,size`
    /// (`1000,8MiB`), or `0` to continue at every boundary; `retention` a duration of at least
    /// `1h`. Any other name, or a value that does not parse, is a `ConfigError` when the worker
    /// starts.
    pub fn set(self, name: &str, value: impl ToString) -> Self {
        self.with(name, value, false)
    }

    pub(crate) fn with(mut self, name: &str, value: impl ToString, internal: bool) -> Self {
        self.overrides.push(Override {
            name: name.to_owned(),
            value: value.to_string(),
            internal,
        });
        self
    }

    fn settings(&self) -> Result<Settings> {
        // § yqsf3z1qs.a@618w2
        let preset = self.preset.ok_or_else(|| {
            Error::ConfigError("a worker needs a preset, Script or Service".into())
        })?;
        // § yqsf3z1qs.b@npgb3
        let unknown: Vec<&str> = self
            .overrides
            .iter()
            .filter(|o| !o.internal && !settings::PUBLIC.contains(&o.name.as_str()))
            .map(|o| o.name.as_str())
            .collect();
        if !unknown.is_empty() {
            return Err(settings::unknown(&unknown));
        }
        // § end yqsf3z1qs.b
        let mut settings = Settings::preset(preset, self.sub.0.store.capabilities().wait);
        for o in &self.overrides {
            settings.apply(&o.name, &o.value)?;
        }
        settings.validate()?;
        Ok(settings)
    }

    /// Starts the worker on the current tokio runtime; `shutdown` stops it.
    pub fn start(self) -> Result<Worker> {
        let settings = self.settings()?;
        let (sub, workflows, shift) = (self.sub, self.workflows, self.shift);
        let inner = &sub.0;
        #[cfg(feature = "testing")]
        let worker = match &inner.env {
            Some(env) => env.worker(workflows, settings)?,
            None => real(&sub, workflows, settings, shift)?,
        };
        #[cfg(not(feature = "testing"))]
        let worker = real(&sub, workflows, settings, shift)?;
        let mut workers = inner.workers.lock().expect("never poisoned");
        workers.retain(|w| w.strong_count() > 0);
        workers.push(Arc::downgrade(&worker.wakes()));
        Ok(worker)
    }

    /// Runs the worker until SIGTERM or Ctrl-C, then shuts it down.
    pub async fn serve(self) -> Result<()> {
        let signals = crate::worker::Signals::listen()?;
        self.start()?.serve(signals).await
    }

    /// Starts the worker and drains it, as `Worker::drain`.
    pub async fn drain(self, within: std::time::Duration) -> Result<()> {
        self.start()?.drain(within).await
    }

    /// Starts the worker and settles it, as `Worker::settle`.
    pub async fn settle(self) -> Result<Settled> {
        self.start()?.settle().await
    }
}

fn real(
    sub: &Substantial,
    workflows: Vec<Workflow<serde_json::Value>>,
    settings: Settings,
    shift: Option<Arc<AtomicI64>>,
) -> Result<Worker> {
    let inner = &sub.0;
    let died = inner.died.clone();
    let died: OnDeath = Arc::new(move |e: &Error| {
        died.send_replace(Some(Arc::new(e.again())));
    });
    let metering = inner.metering.clone();
    let clock = match shift {
        None => Clock::Real,
        Some(ms) => Clock::Shifted(ms),
    };
    Worker::start(
        inner.store.clone(),
        workflows,
        settings,
        died,
        inner.ends.clone(),
        metering,
        clock,
    )
}
