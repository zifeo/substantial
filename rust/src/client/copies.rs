//! What a chain recorded since a cursor, and its copies: a snapshot of a chain at rest, imported
//! into another namespace or back (I-17).

use super::run::{HistoryEvent, Run, not_found};
use super::{Substantial, datetime};
use crate::error::{Error, Failure, Result};
use crate::names::check_key;
use crate::plan;
use crate::proto::boundary::v1::{
    self as b, change, changes, imported, plan_input::Plan, plan_step::Step, snapshot,
};
use crate::workflow::AsWorkflow;

/// One typed publication shared by a workflow and its readers.
pub struct Projection<T>(String, std::marker::PhantomData<fn() -> T>);

impl<T> Projection<T> {
    pub fn new(key: &str) -> Result<Self> {
        // § px8dv58y7.a@q74e6
        check_key("published key", key)?;
        Ok(Self(key.to_owned(), std::marker::PhantomData))
    }

    pub fn publish(&self, context: &crate::Context, value: &T) -> Result<()>
    where
        T: serde::Serialize,
    {
        context.publish(&self.0, value)
    }

    pub async fn read<O>(&self, run: &Run<O>) -> Result<Option<T>>
    where
        T: serde::de::DeserializeOwned,
    {
        run.read(&self.0).await
    }
}

/// What a chain recorded since a cursor.
#[derive(Clone, Debug, PartialEq)]
pub struct Changes {
    /// In the order recorded.
    pub items: Vec<Change>,
    /// Where the next call goes on from: plain text, to keep.
    pub cursor: String,
    /// The runs whose changes are lost, if some are.
    pub gap: Option<Gap>,
}

/// One change of a chain.
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    /// An event, of the run it names: a run after another one goes on from it, compressed.
    Event(HistoryEvent),
    /// The chain goes on as `run`, a retry or a reset of the run before: that run's events are now
    /// `history`, those of them that `run` replays.
    Rewound {
        run: String,
        history: Vec<HistoryEvent>,
    },
}

/// The runs after `after` and before `before` are past their retention: the changes start with
/// those of `before`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gap {
    /// The cursor's run, `None` for a call without a cursor.
    pub after: Option<String>,
    pub before: String,
}

/// What an import did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Imported {
    /// The chain was not there.
    Created,
    /// The snapshot goes on from the copy that was there, and is in its place.
    Continued,
    /// The copy that was there is the same.
    Unchanged,
}

/// Where the copy of a chain that a namespace holds and a snapshot of it part.
#[derive(Clone, Debug, PartialEq)]
pub struct Apart {
    pub chain: String,
    pub run: String,
    /// The first event that differs, as `Run::history` numbers them from zero; `None` when only the
    /// run is known, as both copies were compressed since.
    pub event: Option<u64>,
    /// That event in the copy held, `None` past its last.
    pub held: Option<ApartEvent>,
    /// That event in the snapshot, `None` past its last.
    pub given: Option<ApartEvent>,
    pub message: String,
}

/// The kind and the fields of an event, as a `HistoryEvent`'s.
#[derive(Clone, Debug, PartialEq)]
pub struct ApartEvent {
    pub kind: String,
    pub data: serde_json::Value,
}

impl std::fmt::Display for Apart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: chain {}, run {}",
            self.message, self.chain, self.run
        )?;
        if let Some(event) = self.event {
            write!(f, ", event {event}")?;
        }
        for (copy, event) in [("held", &self.held), ("given", &self.given)] {
            if let Some(event) = event {
                write!(f, "; {copy}: {} {}", event.kind, event.data)?;
            }
        }
        Ok(())
    }
}

fn events(events: Vec<b::HistoryEvent>) -> Result<Vec<HistoryEvent>> {
    events.into_iter().map(TryInto::try_into).collect()
}

impl TryFrom<b::Change> for Change {
    type Error = Error;

    fn try_from(c: b::Change) -> Result<Self> {
        match c.change {
            Some(change::Change::Event(e)) => Ok(Change::Event(e.try_into()?)),
            Some(change::Change::Rewound(r)) => Ok(Change::Rewound {
                run: r.run,
                history: events(r.history)?,
            }),
            None => Err(Error::Protocol("an empty change".into())),
        }
    }
}

fn not_at_rest(n: b::NotAtRest) -> Error {
    Error::NotAtRest {
        chain: n.chain,
        message: n.message,
    }
}

impl<O> Run<O> {
    /// Follow pages through retries and resets. Drop the stream to stop polling.
    pub fn watch(
        &self,
        cursor: Option<&str>,
        interval: std::time::Duration,
    ) -> impl futures::Stream<Item = Result<Changes>> + '_ {
        futures::stream::try_unfold(cursor.map(str::to_owned), move |mut cursor| async move {
            // § cbry7zn19@phv8e
            if crate::shared::call_millis(interval)? == 0 {
                return Err(Error::InvalidArgument("invalid watch interval".into()));
            }
            loop {
                let page = self.changes(cursor.as_deref()).await?;
                cursor = Some(page.cursor.clone());
                if !page.items.is_empty() || page.gap.is_some() {
                    return Ok(Some((page, cursor)));
                }
                tokio::time::sleep(interval).await;
            }
        })
    }

    /// The events the chain recorded since `cursor`, a `Changes::cursor` of an earlier call, or
    /// since its first run without one, through its compressions, retries and resets. One read,
    /// and one more for each run the chain left since. `InvalidArgument` for a cursor of another
    /// chain.
    pub async fn changes(&self, cursor: Option<&str>) -> Result<Changes> {
        check_key("run id", self.chain())?;
        let plan = b::ChangesPlan {
            prefix: String::new(),
            chain: self.chain().to_owned(),
            since: cursor.map(str::to_owned),
        };
        match self.sub.plan(Plan::Changes(plan)).await? {
            Step::Changes(b::Changes {
                changes: Some(outcome),
            }) => match outcome {
                changes::Changes::Since(s) => Ok(Changes {
                    items: s
                        .changes
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<_>>()?,
                    cursor: s.cursor,
                    gap: s.gap.map(|g| Gap {
                        after: g.after,
                        before: g.before,
                    }),
                }),
                changes::Changes::NoChain(_) => Err(not_found(self.chain())),
                changes::Changes::NotOfChain(message) => Err(Error::InvalidArgument(message)),
                changes::Changes::Failed(f) => Err(Error::StoreError(f.message)),
            },
            other => Err(plan::unexpected("changes", other)),
        }
    }

    /// The chain as one JSON text, which `Substantial::import` takes: the start and the events of
    /// its last run, its published values, its unread messages, and the same of each child it
    /// still waits on. It holds no lease and no queue, and is kept as it is: an import refuses a
    /// text that changed. For the chain and for each of these children, a read of the head and a
    /// listing of its messages, and a read of each message found there.
    ///
    /// `NotAtRest` while a worker runs the chain or one of these children: `Worker::settle` first.
    pub async fn snapshot(&self) -> Result<String> {
        check_key("run id", self.chain())?;
        let plan = b::SnapshotPlan {
            prefix: String::new(),
            chain: self.chain().to_owned(),
            now: Some(self.sub.now()),
        };
        match self.sub.plan(Plan::Snapshot(plan)).await? {
            Step::Snapshot(b::Snapshot {
                snapshot: Some(outcome),
            }) => match outcome {
                snapshot::Snapshot::Taken(text) => Ok(text),
                snapshot::Snapshot::NotAtRest(n) => Err(not_at_rest(n)),
                snapshot::Snapshot::NoChain(_) => Err(not_found(self.chain())),
                snapshot::Snapshot::Failed(f) => Err(Error::StoreError(f.message)),
            },
            other => Err(plan::unexpected("snapshot", other)),
        }
    }
}

impl Substantial {
    /// Writes a snapshot of a chain, `Run::snapshot`'s text, into this namespace, where its workers
    /// go on with it: its timers, its messages and the children it waits on. A chain that is there
    /// already is replaced only by a snapshot that goes on from it, keeping its unread messages;
    /// any other is `ImportRefused`, which says where the two part, and writes nothing.
    ///
    /// `NotAtRest` while a worker holds the chain here, `InvalidArgument` for a text that is no
    /// snapshot or changed since it was taken. An import that failed halfway is done again.
    pub async fn import(&self, snapshot: &str) -> Result<Imported> {
        let plan = b::ImportPlan {
            prefix: String::new(),
            snapshot: snapshot.to_owned(),
            now: Some(self.now()),
        };
        let outcome = match self.plan(Plan::Import(plan)).await? {
            Step::Imported(b::Imported {
                imported: Some(outcome),
            }) => outcome,
            other => return Err(plan::unexpected("import", other)),
        };
        let (imported, copy) = match outcome {
            imported::Imported::Created(c) => (Imported::Created, c),
            imported::Imported::Continued(c) => (Imported::Continued, c),
            imported::Imported::Unchanged(c) => (Imported::Unchanged, c),
            imported::Imported::Refused(a) => {
                let shown = |e: Option<imported::Shown>| {
                    e.map(|e| {
                        Ok::<_, Error>(ApartEvent {
                            kind: e.kind,
                            data: serde_json::from_slice(&e.data)?,
                        })
                    })
                    .transpose()
                };
                return Err(Error::ImportRefused(Box::new(Apart {
                    chain: a.chain,
                    run: a.run,
                    event: a.event,
                    held: shown(a.held)?,
                    given: shown(a.given)?,
                    message: a.message,
                })));
            }
            imported::Imported::NotAtRest(n) => return Err(not_at_rest(n)),
            imported::Imported::Failed(f) => return Err(Error::StoreError(f.message)),
        };
        for workflow in &copy.workflows {
            self.wake_workers(workflow);
        }
        Ok(imported)
    }
}

/// What new code makes of a recorded history.
#[derive(Clone, Debug, PartialEq)]
pub enum Trial {
    /// It makes every call the history holds, with the same values, up to where the history ends.
    Same,
    /// It makes another call, or gives one another value: the message holds the call it made and
    /// the one recorded, after the line that made it for a script.
    Differs(Failure),
    /// It raises an error that would block the run.
    Fails(Failure),
}

impl<O> Run<O> {
    /// Tries `workflow` on the history of the chain's last run, as a worker of that code would
    /// replay it, but that a call must also give what it gave: a child its input, a message or a
    /// published value its value, and a step of a script or of a Wasm workflow its arguments, which
    /// their history holds. No step runs, nothing is written, and the run goes on with its own
    /// code. One read.
    pub async fn try_with<W: AsWorkflow>(&self, workflow: W) -> Result<Trial> {
        check_key("run id", self.chain())?;
        let workflow = workflow.workflow().untyped();
        let trial = self.sub.trial(self.chain(), &workflow).await?;
        trial.ok_or_else(|| not_found(self.chain()))
    }
}

/// What a worker that settled leaves behind.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settled {
    /// The runs due that it left alone, as another worker holds them.
    pub held: Vec<Held>,
}

/// A run another worker holds, alive or not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    pub chain: String,
    /// The id of the worker, `Worker::id`.
    pub worker: String,
    /// When any worker may take the run, unless that one renews its lease before.
    pub until: chrono::DateTime<chrono::Utc>,
}

impl TryFrom<b::agent_command::Held> for Held {
    type Error = Error;

    fn try_from(h: b::agent_command::Held) -> Result<Self> {
        let until = (h.until).ok_or_else(|| Error::Protocol("a held run without a time".into()))?;
        Ok(Held {
            chain: h.run,
            worker: h.worker,
            until: datetime(&until),
        })
    }
}
