//! An in-memory stand-in for the agent machine: it wins or loses every commit and keeps the
//! history and inbox a store would hold.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};

use crate::clock::{Clock, Inbox, Ready};
use crate::core::Core;
use crate::proto::boundary::v1::{self as b, CommitKind, replay_end};
use crate::proto::layout::v1::{self as layout, Time, event::Kind};
use crate::store::MemoryStore;
use crate::worker::Event;
use crate::worker::replay::{Host, ToReplay, replay};
use crate::workflow::{Untyped, json};
use crate::{Context, Error, Workflow};

pub(super) struct Harness {
    pub(super) core: Core,
    pub(super) workflow: Untyped,
    pub(super) input: Vec<u8>,
    pub(super) history: Vec<layout::Event>,
    pub(super) next_n: u64,
    pub(super) inbox: Vec<b::InboxMessage>,
    /// The messages of a cancel told the replay while its first commit waits for its answer.
    pub(super) arriving: Vec<b::InboxMessage>,
    /// The messages of a cancel told the replay once it lingers paused after a suspension, then
    /// resumed by a wakeup that does not carry them; none lingers without.
    pub(super) paused_arrival: Vec<b::InboxMessage>,
    pub(super) clock: Arc<AtomicI64>,
}

pub(super) struct Replayed {
    pub(super) commits: Vec<b::Commit>,
    pub(super) end: replay_end::End,
}

impl Replayed {
    pub(super) fn events(&self) -> Vec<Kind> {
        self.commits
            .iter()
            .flat_map(|c| c.segment.clone().unwrap().events)
            .map(|e| e.kind.unwrap())
            .collect()
    }

    pub(super) fn kinds(&self) -> Vec<CommitKind> {
        self.commits.iter().map(|c| c.kind()).collect()
    }

    pub(super) fn next_wake(&self) -> Option<i64> {
        match &self.end {
            replay_end::End::Idle(idle) => idle.next_wake.as_ref().map(|t| t.ms),
            replay_end::End::Dropped(_) => panic!("dropped"),
            replay_end::End::Blocked(f) => panic!("blocked: {f:?}"),
        }
    }
}

impl Harness {
    pub(super) fn new<O>(workflow: Workflow<O>) -> Self {
        Self {
            core: Core::new().unwrap(),
            workflow: workflow.untyped(),
            input: b"{}".to_vec(),
            history: vec![],
            next_n: 0,
            inbox: vec![],
            arriving: vec![],
            paused_arrival: vec![],
            clock: Arc::new(AtomicI64::new(0)),
        }
    }

    pub(super) fn message(&mut self, key: &str, name: &str, value: &str) {
        let message = inbox_message(key, name, value);
        self.inbox.push(message);
    }

    /// A message told the replay as `AgentCommand.arrived` while its first commit waits.
    pub(super) fn arrive(&mut self, key: &str, name: &str, value: &str) {
        let message = inbox_message(key, name, value);
        self.arriving.push(message);
    }

    /// A message told the replay as `AgentCommand.arrived` while it lingers paused.
    pub(super) fn arrive_paused(&mut self, key: &str, name: &str, value: &str) {
        let message = inbox_message(key, name, value);
        self.paused_arrival.push(message);
    }

    pub(super) fn run_input(&self, now: i64) -> b::RunInput {
        let start = layout::Start {
            workflow: self.workflow.name().into(),
            input: Some(json(self.input.clone()).unwrap()),
            chain: "run-1".into(),
            created_at: Some(Time { ms: 0 }),
            ..Default::default()
        };
        b::RunInput {
            run: "run-1".into(),
            start: Some(start),
            history: self.history.clone(),
            history_bytes: 0,
            next_n: self.next_n,
            inbox: self.inbox.clone(),
            claim: false,
            now: Some(Time { ms: now }),
            seed: vec![42; 32],
            prefix: String::new(),
            worker: "test".into(),
            settings: Some(b::RunSettings {
                commit_every_ms: 0,
                continue_as_new_after_segments: 1000,
                continue_as_new_after_bytes: 8 << 20,
                dedup_window_ms: 86_400_000,
                retention: Some(b::Retention { days: 30 }),
                prices: None,
                max_history_bytes: 128 << 20,
                max_history_events: 100_000,
                max_replay_inbox: 10_000,
                max_seen: 100_000,
                history_warn_percent: 80,
            }),
            cost: Some(layout::Cost::default()),
            highest_version: None,
            children: Vec::new(),
            strict: false,
        }
    }

    /// Replays at `now`, winning or losing every commit, and keeps what was committed.
    pub(super) async fn replay_with(&mut self, now: i64, won: bool) -> Replayed {
        self.clock.store(now, Ordering::SeqCst);
        let events: Arc<Inbox<Event>> = Arc::default();
        let tell: Arc<Inbox<ToReplay>> = Arc::default();
        let input = self.run_input(now);
        let host = Host {
            core: self.core.clone(),
            store: Arc::new(MemoryStore::open("harness").unwrap()),
            clock: Clock::Fixed(self.clock.clone()),
            metering: Default::default(),
        };
        tokio::spawn(replay(
            host,
            input.run.clone(),
            self.workflow.clone(),
            crate::shared::minutes(5),
            input,
            None,
            events.clone(),
            tell.clone(),
        ));
        let mut commits = vec![];
        let mut cost = layout::Cost::default();
        let signal: Arc<dyn Ready> = events.clone();
        loop {
            Clock::Real.wait(std::slice::from_ref(&signal), None).await;
            match events.pop().unwrap() {
                Event::Commit(_, commit) => {
                    let segment = commit.segment.clone().unwrap();
                    // As the agent does: the chain's cost after a progress commit won.
                    let progress = won && commit.kind() == b::CommitKind::Progress;
                    let suspends = commit.kind() == b::CommitKind::Suspend;
                    cost = segment.cost.clone().unwrap_or_default();
                    if !self.arriving.is_empty() {
                        tell.push(ToReplay::Arrived(std::mem::take(&mut self.arriving)));
                    }
                    tell.push(ToReplay::Committed {
                        n: segment.n,
                        won,
                        inbox: Vec::new(),
                        cost: progress.then(|| Box::new(segment.cost.clone().unwrap_or_default())),
                        linger: won && suspends && !self.paused_arrival.is_empty(),
                    });
                    if won {
                        self.history.extend(segment.events);
                        self.next_n = segment.n + 1;
                        self.inbox.retain(|m| !commit.consumed.contains(&m.key));
                        commits.push(*commit);
                    }
                }
                Event::Ended(_, _, true) => {
                    tell.push(ToReplay::Arrived(std::mem::take(&mut self.paused_arrival)));
                    let resume = b::RunResume {
                        now: Some(Time {
                            ms: self.clock.load(Ordering::SeqCst),
                        }),
                        inbox: Vec::new(),
                        cost: Some(cost.clone()),
                        seed: vec![42; 32],
                    };
                    tell.push(ToReplay::Resume(Box::new(resume), None));
                }
                Event::Ended(_, end, false) => return Replayed { commits, end },
                _ => unreachable!("a replay sends commits and its end"),
            }
        }
    }

    pub(super) async fn replay(&mut self, now: i64) -> Replayed {
        self.replay_with(now, true).await
    }
}

fn inbox_message(key: &str, name: &str, value: &str) -> b::InboxMessage {
    let body = layout::Message {
        id: format!("id-{key}"),
        name: name.into(),
        value: Some(json(value.as_bytes().to_vec()).unwrap()),
        sent_at: Some(Time { ms: 0 }),
        ended: None,
    };
    b::InboxMessage {
        key: key.into(),
        body: Some(body),
    }
}

pub(super) fn completed(r: &Replayed) -> Option<serde_json::Value> {
    r.events().into_iter().find_map(|k| match k {
        Kind::Completed(c) => match c.value.unwrap().kind.unwrap() {
            layout::value::Kind::Json(bytes) => Some(serde_json::from_slice(&bytes).unwrap()),
            other => panic!("{other:?}"),
        },
        _ => None,
    })
}

pub(super) fn failed(r: &Replayed) -> Option<layout::Failure> {
    r.events().into_iter().find_map(|k| match k {
        Kind::Failed(f) => f.error,
        _ => None,
    })
}

/// The error a replay blocked with, which recorded nothing.
pub(super) fn blocked(r: &Replayed) -> Option<layout::Failure> {
    match &r.end {
        replay_end::End::Blocked(f) => {
            assert!(r.commits.is_empty(), "a blocked replay records nothing");
            Some(f.clone())
        }
        _ => None,
    }
}

pub(super) fn counter() -> Arc<AtomicU32> {
    Arc::new(AtomicU32::new(0))
}

pub(super) fn counting_step(
    c: &Context,
    name: &str,
    runs: &Arc<AtomicU32>,
    value: u32,
) -> crate::Step<u32> {
    let runs = runs.clone();
    c.step(name, move || {
        let runs = runs.clone();
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(value)
        }
    })
}
