//! How an error of a verb enters a script, and which error a run ends with when it leaves again.

use std::collections::VecDeque;

use guestbox::{Bound, End};
use serde_json::{Value, json};

use super::Loaded;
use crate::error::{Error, Failure};

/// Whether a script may catch `e`: a failure of what it asked, never control flow or a failure
/// of its worker.
fn catchable(e: &Error) -> bool {
    // § one arrjxmqv3@5q1fk
    matches!(
        e,
        Error::StepFailed { .. }
            | Error::Failed(_)
            | Error::Fail(_)
            | Error::RunFailed { .. }
            | Error::RunNotFound { .. }
            | Error::RunEnded { .. }
            | Error::WaitTimeout { .. }
            | Error::BudgetExceeded { .. }
            | Error::RolledBack(_)
            | Error::UndoFailed { .. }
            | Error::InvalidArgument(_)
            | Error::ValueTooLarge { .. }
    )
}

fn inner(f: &Failure) -> Value {
    json!({ "kind": f.kind, "message": f.message, "details": f.details })
}

/// `e` as a script reads it.
fn seen(e: &Error) -> guestbox::Failure {
    let (kind, details) = match e {
        Error::StepFailed { cause, .. } => ("StepFailed", Some(json!({ "cause": inner(cause) }))),
        Error::Failed(f) | Error::Fail(f) => (f.kind.as_str(), f.details.clone()),
        Error::RunFailed {
            run,
            status,
            error,
            cause,
        } => {
            let (status, cause) = (status.to_string(), cause.as_deref().map(inner));
            let details =
                json!({ "run": run, "status": status, "error": inner(error), "cause": cause });
            ("RunFailed", Some(details))
        }
        Error::RunNotFound { chain } => ("RunNotFound", Some(json!({ "chain": chain }))),
        Error::RunEnded { run, status } => {
            let details = json!({ "run": run, "status": status.to_string() });
            ("RunEnded", Some(details))
        }
        Error::WaitTimeout { .. } => ("WaitTimeout", None),
        Error::BudgetExceeded { meter, limit, used } => {
            let details = json!({ "meter": meter, "limit": limit, "used": used });
            ("BudgetExceeded", Some(details))
        }
        Error::RolledBack(_) => ("RolledBack", None),
        Error::UndoFailed { step, error } => {
            let details = json!({ "step": step, "error": inner(error) });
            ("UndoFailed", Some(details))
        }
        Error::InvalidArgument(_) => ("InvalidArgument", None),
        Error::ValueTooLarge { .. } => ("ValueTooLarge", None),
        _ => ("Error", None),
    };
    // Its kind apart, as the script has it.
    let message = match e {
        Error::Failed(f) | Error::Fail(f) => f.message.clone(),
        Error::RolledBack(reason) => reason.clone(),
        e => e.to_string(),
    };
    guestbox::Failure {
        kind: kind.to_owned(),
        message,
        details,
    }
}

/// The errors a script was given or made, for its run to end with one it lets out. A script makes as
/// many as it likes, so the latest alone are kept: the one it lets out is among them.
#[derive(Default)]
pub(super) struct Raised(VecDeque<(guestbox::Failure, Error)>);

const KEPT: usize = 256;
const KEPT_BYTES: usize = 4 << 20;

impl Raised {
    fn keep(&mut self, seen: guestbox::Failure, e: Error) {
        // The same again tells nothing new, and a script may repeat one without end.
        self.0.retain(|(f, _)| *f != seen);
        self.0.push_back((seen, e));
        let bytes = |f: &guestbox::Failure| f.kind.len() + f.message.len();
        let mut held: usize = self.0.iter().map(|(f, _)| bytes(f)).sum();
        while self.0.len() > KEPT || (held > KEPT_BYTES && self.0.len() > 1) {
            held -= self.0.pop_front().map_or(0, |(f, _)| bytes(&f));
        }
    }

    /// `e` as the script sees it, or `Err` for one that ends its run without it.
    pub(super) fn give(&mut self, e: Error) -> Result<guestbox::Failure, Error> {
        if !catchable(&e) {
            return Err(e);
        }
        let seen = seen(&e);
        self.keep(seen.clone(), e);
        Ok(seen)
    }

    /// The failure a script makes to end its run failed.
    pub(super) fn made(&mut self, kind: String, message: String) {
        let seen = guestbox::Failure::new(kind.clone(), message.clone());
        self.keep(seen, Error::fail(kind, message));
    }

    // § one arrjxmqv3.a@kcbxz
    /// The error of the host that left the script as `kind` and `message`, if it is one.
    pub(super) fn known(&mut self, kind: &str, message: &str) -> Option<Error> {
        let is = |(f, _): &(guestbox::Failure, Error)| f.kind == kind && f.message == message;
        let i = self.0.iter().rposition(is)?;
        self.0.remove(i).map(|(_, e)| e)
    }

    /// The value a script ended with, or the error its run ends with: one it was given or made, whose
    /// place in the script `left` is told, else a bug of its code, which blocks the run and says its
    /// place itself.
    pub(super) fn ended(
        &mut self,
        script: &Loaded,
        end: End,
        left: impl FnOnce(&Error, String),
    ) -> Result<Value, Error> {
        let raised = match end {
            End::Done(value) => return Ok(value),
            End::Failed { error, .. } => error,
            End::Stopped { bound, line } => return Err(stopped(script, &bound, line)),
        };
        // § cx659q59m@dmhmq
        // § one vx0hcm53y.c@7e5b6
        let place = raised.line.map(|line| format!("{}:{line}", script.name));
        if let Some(e) = self.known(&raised.kind, &raised.message) {
            if let Some(place) = place {
                left(&e, place);
            }
            return Err(e);
        }
        // § one vx0hcm53y.a@v8krn
        let place = place.unwrap_or_else(|| script.name.clone());
        let message = format!("{place}: {}", raised.message);
        Err(bug(script, raised.kind, message))
    }
}

fn bug(script: &Loaded, kind: String, message: String) -> Error {
    Error::Code(Failure {
        kind: script.tongue.bug(kind),
        message,
        retryable: false,
        details: None,
    })
}

/// The error of a script that a bound ended.
fn stopped(script: &Loaded, bound: &Bound, line: Option<u32>) -> Error {
    // § one ewmweve2j.a@wd17z
    let (kind, said) = match bound {
        Bound::Memory => (
            "ScriptBound",
            "the script needs more memory than its bound".to_owned(),
        ),
        Bound::Compute => {
            let most = script.limits.code_time;
            let said = format!("the code computed for more than {most:?} between two verbs");
            ("ScriptBound", said)
        }
        Bound::Stack => (
            "ScriptBound",
            "the script nests its calls too deep".to_owned(),
        ),
        Bound::Text => (
            "ScriptBound",
            "the script gives more between two verbs than the memory of the script".to_owned(),
        ),
        Bound::Engine(said) => ("ScriptEngine", said.clone()),
    };
    let line = line.map_or(String::new(), |line| format!(":{line}"));
    let message = format!("{}{line}: {said}", script.name);
    bug(script, kind.to_owned(), message)
}
