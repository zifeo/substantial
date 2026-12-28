//! How an error of a verb enters a script, and which error a run ends with when it leaves again.

use std::collections::VecDeque;

use serde_json::{Value, json};
use substantial::{Error, Failure};

/// Whether a script may catch `e`: a failure of what it asked, never control flow or a failure of
/// its worker.
fn catchable(e: &Error) -> bool {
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
            let cause = cause.as_deref().map(inner);
            let status = status.to_string();
            (
                "RunFailed",
                Some(
                    json!({ "run": run, "status": status, "error": inner(error), "cause": cause }),
                ),
            )
        }
        Error::RunNotFound { chain } => ("RunNotFound", Some(json!({ "chain": chain }))),
        Error::RunEnded { run, status } => (
            "RunEnded",
            Some(json!({ "run": run, "status": status.to_string() })),
        ),
        Error::WaitTimeout { .. } => ("WaitTimeout", None),
        Error::BudgetExceeded { meter, limit, used } => (
            "BudgetExceeded",
            Some(json!({ "meter": meter, "limit": limit, "used": used })),
        ),
        Error::RolledBack(_) => ("RolledBack", None),
        Error::UndoFailed { step, error } => (
            "UndoFailed",
            Some(json!({ "step": step, "error": inner(error) })),
        ),
        Error::InvalidArgument(_) => ("InvalidArgument", None),
        Error::ValueTooLarge { .. } => ("ValueTooLarge", None),
        _ => ("Error", None),
    };
    guestbox::Failure {
        kind: kind.to_owned(),
        message: message(e),
        details,
    }
}

/// What `e` says, its kind apart.
fn message(e: &Error) -> String {
    match e {
        Error::Failed(f) | Error::Fail(f) => f.message.clone(),
        Error::RolledBack(reason) => reason.clone(),
        e => e.to_string(),
    }
}

/// `e` as it ends or blocks a run once it left a script at `place`, which its message starts with.
fn placed(e: Error, place: &str) -> Error {
    let kind = seen(&e).kind;
    let failure = |message: String| Failure {
        kind: kind.clone(),
        message: format!("{place}: {message}"),
        retryable: false,
        details: None,
    };
    match e {
        // The host would no longer know the step it failed in.
        e @ Error::StepFailed { .. } => e,
        Error::Fail(f) => Error::Fail(failure(f.message)),
        // What the script gave a verb is its own to correct.
        e @ (Error::InvalidArgument(_) | Error::ValueTooLarge { .. }) => {
            Error::Code(failure(message(&e)))
        }
        e => Error::Failed(failure(message(&e))),
    }
}

/// The errors a script was given or made, for its run to end with one it lets out. A script makes as
/// many as it likes, so the latest alone are kept: the one it lets out is among them.
#[derive(Default)]
pub(crate) struct Raised(VecDeque<(guestbox::Failure, Error)>);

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
    pub(crate) fn give(&mut self, e: Error) -> Result<guestbox::Failure, Error> {
        if !catchable(&e) {
            return Err(e);
        }
        let seen = seen(&e);
        self.keep(seen.clone(), e);
        Ok(seen)
    }

    /// The failure a script makes with `Fail`, which ends its run failed.
    pub(crate) fn made(&mut self, kind: String, message: String) {
        let seen = guestbox::Failure::new(kind.clone(), message.clone());
        self.keep(seen, Error::fail(kind, message));
    }

    /// The error that left the script `file` as `raised`: the one it was given or made, else a bug of
    /// its code, which blocks the run.
    pub(crate) fn left(&mut self, file: &str, raised: guestbox::Raised) -> Error {
        let known = (self.0.iter())
            .rposition(|(f, _)| f.kind == raised.kind && f.message == raised.message);
        if let Some(i) = known {
            let (_, e) = self.0.remove(i).expect("found above");
            return match raised.line {
                Some(line) => placed(e, &format!("{file}:{line}")),
                None => e,
            };
        }
        let at = raised.line.map_or(String::new(), |line| format!(":{line}"));
        Error::Code(Failure {
            message: format!("{file}{at}: {}", raised.message),
            kind: raised.kind,
            retryable: false,
            details: None,
        })
    }
}

/// The error of a script that a bound ended.
pub(crate) fn stopped(file: &str, bound: &guestbox::Bound) -> Error {
    use guestbox::Bound;
    let (kind, message) = match bound {
        Bound::Memory => (
            "ScriptBound",
            "it asks for more memory than its bound".to_owned(),
        ),
        Bound::Compute => (
            "ScriptBound",
            "it computes past its time between two verbs".to_owned(),
        ),
        Bound::Stack => ("ScriptBound", "it nests its calls too deep".to_owned()),
        Bound::Text => (
            "ScriptBound",
            "it gives more in one turn than its bound".to_owned(),
        ),
        Bound::Engine(said) => ("ScriptEngine", said.clone()),
    };
    Error::Code(Failure {
        kind: kind.to_owned(),
        message: format!("{file}: {message}"),
        retryable: false,
        details: None,
    })
}
