use std::cell::RefCell;
use std::fmt;

use serde::Deserialize;
use serde_json::Value;

use crate::__bindings::exports::substantial::wasm::workflow::End;
use crate::__bindings::substantial::wasm::context as wit;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A failure, with the fields of every host's.
#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    pub kind: String,
    pub message: String,
    pub retryable: bool,
    pub details: Option<serde_json::Value>,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

/// An error a verb raised, of a kind without a variant of its own: its failure as the host gave it.
#[derive(Clone, Debug, PartialEq)]
pub struct Raised(Failure);

impl Raised {
    pub fn failure(&self) -> &Failure {
        &self.0
    }
}

/// How a run stands, of those an error names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunStatus {
    Completed,
    Failed,
    Cancelled,
}

impl fmt::Display for RunStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        })
    }
}

/// The errors of a Wasm workflow's code, named as the Rust host's. One a verb raised keeps the
/// failure the host gave, so that returning it ends the run as the host's own code would.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A step out of attempts, or failed by an error that is not retryable.
    StepFailed {
        error: Failure,
        cause: Box<Failure>,
    },
    /// The run is cancelled, or the code cancels it with `c.cancel(..)`.
    Cancelled(String),
    /// A `receive` whose timeout passed with no message.
    WaitTimeout,
    NonDeterminism(String),
    InvalidArgument(String),
    /// A value of the code that does not encode or decode: returned, it blocks the run until a
    /// fix of the code is deployed.
    Json(String),
    /// A failure the code raises on purpose, [`Error::fail`]: the run ends failed with it.
    Fail(Failure),
    /// The run passed a limit of its history: it ends failed with `HistoryTooLarge`, whatever
    /// the code does next.
    HistoryTooLarge(String),
    /// What `c.rollback(..)` gives, to return.
    RolledBack(String),
    /// An undo had no attempt left; `step` is the undo's step, `<step>.undo`.
    UndoFailed {
        step: String,
        error: Failure,
    },
    /// Control flow of `continue_as_new` and `iterate`: returned from the workflow, never handled.
    ContinuedAsNew(Raised),
    /// No such chain, or no such child of this one.
    RunNotFound {
        chain: String,
    },
    RunEnded {
        run: String,
        status: RunStatus,
    },
    /// The chain awaited ended failed or cancelled. `cause` is the `StepFailed` cause of the step
    /// that failed it, else `None`.
    RunFailed {
        run: String,
        status: RunStatus,
        error: Box<Failure>,
        cause: Option<Box<Failure>>,
    },
    /// The run passed the `limit` of its budget on `meter`: it ends failed with it whatever the code
    /// does.
    BudgetExceeded {
        meter: String,
        limit: u64,
        used: u64,
    },
    /// Any other error a verb raised.
    Raised(Raised),
}

impl Error {
    /// A failure the code raises on purpose: returned, the run ends failed with `kind` as its
    /// error type.
    pub fn fail(kind: impl Into<String>, message: impl Into<String>) -> Self {
        Error::Fail(Failure {
            kind: kind.into(),
            message: message.into(),
            retryable: false,
            details: None,
        })
    }

    /// The failure type of the error, which ends or blocks the run when the code returns it.
    pub fn kind(&self) -> &str {
        match self {
            Error::StepFailed { .. } => "StepFailed",
            Error::Cancelled(_) => "Cancelled",
            Error::Json(_) => "Json",
            Error::Fail(f) => &f.kind,
            Error::HistoryTooLarge(_) => "HistoryTooLarge",
            Error::RolledBack(_) => "RolledBack",
            Error::UndoFailed { .. } => "UndoFailed",
            Error::WaitTimeout => "WaitTimeout",
            Error::NonDeterminism(_) => "NonDeterminism",
            Error::InvalidArgument(_) => "InvalidArgument",
            Error::ContinuedAsNew(r) | Error::Raised(r) => &r.0.kind,
            Error::RunNotFound { .. } => "RunNotFound",
            Error::RunEnded { .. } => "RunEnded",
            Error::RunFailed { .. } => "RunFailed",
            Error::BudgetExceeded { .. } => "BudgetExceeded",
        }
    }

    pub(crate) fn end(self) -> End {
        match self {
            Error::Cancelled(reason) => End::Cancelled(reason),
            Error::StepFailed { error, .. } => End::Failed(error.into()),
            Error::Json(message) => End::Failed(wit::Failure {
                kind: "Json".into(),
                message,
                retryable: false,
                details: None,
            }),
            Error::Fail(f) => End::Failed(f.into()),
            Error::ContinuedAsNew(r) | Error::Raised(r) => End::Failed(r.0.into()),
            other => End::Failed(raised_as(&other).into()),
        }
    }
}

thread_local! {
    /// The failures the verbs raised of a kind whose variant holds less than its failure, by how
    /// their error reads, so that the code returning one ends its run with the failure the host
    /// gave, which it matches.
    static RAISED: RefCell<Vec<(String, Failure)>> = const { RefCell::new(Vec::new()) };
}

/// The failure the host gave of `error`, the last one, else a failure of the code's.
fn raised_as(error: &Error) -> Failure {
    let shown = error.to_string();
    let found = RAISED.with(|r| {
        (r.borrow().iter().rev())
            .find(|(of, f)| f.kind == error.kind() && *of == shown)
            .map(|(_, f)| f.clone())
    });
    found.unwrap_or_else(|| Failure {
        kind: error.kind().to_owned(),
        message: match error {
            Error::NonDeterminism(m)
            | Error::InvalidArgument(m)
            | Error::HistoryTooLarge(m)
            | Error::RolledBack(m) => m.clone(),
            _ => shown,
        },
        retryable: false,
        details: None,
    })
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::StepFailed { error, cause } => write!(f, "{error} (cause: {cause})"),
            Error::Cancelled(reason) => write!(f, "Cancelled: {reason}"),
            Error::Json(message) => write!(f, "Json: {message}"),
            Error::Fail(failure) => failure.fmt(f),
            Error::HistoryTooLarge(m) => write!(f, "HistoryTooLarge: {m}"),
            Error::RolledBack(reason) => write!(f, "rolled back: {reason}"),
            Error::UndoFailed { step, error } => write!(f, "undo {step} failed: {error}"),
            Error::WaitTimeout => write!(f, "WaitTimeout"),
            Error::NonDeterminism(m) => write!(f, "NonDeterminism: {m}"),
            Error::InvalidArgument(m) => write!(f, "InvalidArgument: {m}"),
            Error::ContinuedAsNew(_) => write!(f, "continued as new"),
            Error::RunNotFound { chain } => write!(f, "no chain {chain}"),
            Error::RunEnded { run, status } => write!(f, "run {run} has ended, {status}"),
            Error::RunFailed {
                run, status, error, ..
            } => write!(f, "run {run} {status}: {error}"),
            Error::BudgetExceeded { meter, limit, used } => {
                write!(
                    f,
                    "budget exceeded: {meter} used {used}, over the limit of {limit}"
                )
            }
            Error::Raised(r) => r.0.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Json(e.to_string())
    }
}

/// The details the host gives with an error of the kinds below.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Details {
    chain: String,
    run: String,
    step: String,
    status: String,
    error: Option<Value>,
    meter: String,
    limit: String,
    used: String,
}

impl Details {
    fn status(&self) -> RunStatus {
        match self.status.as_str() {
            "failed" => RunStatus::Failed,
            "cancelled" => RunStatus::Cancelled,
            _ => RunStatus::Completed,
        }
    }

    fn error(&self) -> Failure {
        let error = self.error.clone().unwrap_or_default();
        let text = |key: &str| error[key].as_str().unwrap_or_default().to_owned();
        Failure {
            kind: text("type"),
            message: text("message"),
            retryable: error["retryable"] == true,
            details: error.get("details").filter(|d| !d.is_null()).cloned(),
        }
    }
}

impl From<wit::Raised> for Error {
    fn from(r: wit::Raised) -> Self {
        let failure = Failure::from(r.failure);
        let cause = r.cause.map(|c| Box::new(Failure::from(c)));
        let given = failure.details.clone().unwrap_or_default();
        let given: Details = serde_json::from_value(given).unwrap_or_default();
        let message = failure.message.clone();
        let error = match (failure.kind.as_str(), cause) {
            ("StepFailed", Some(cause)) => {
                return Error::StepFailed {
                    error: failure,
                    cause,
                };
            }
            ("Cancelled", _) => return Error::Cancelled(message),
            ("ContinuedAsNew", _) => return Error::ContinuedAsNew(Raised(failure)),
            ("WaitTimeout", _) => Error::WaitTimeout,
            ("NonDeterminism", _) => Error::NonDeterminism(message),
            ("InvalidArgument", _) => Error::InvalidArgument(message),
            ("HistoryTooLarge", _) => Error::HistoryTooLarge(message),
            ("RolledBack", _) => Error::RolledBack(message),
            ("UndoFailed", _) if !given.step.is_empty() => Error::UndoFailed {
                error: given.error(),
                step: given.step,
            },
            ("RunNotFound", _) if !given.chain.is_empty() => {
                Error::RunNotFound { chain: given.chain }
            }
            ("RunEnded", _) if !given.run.is_empty() => Error::RunEnded {
                status: given.status(),
                run: given.run,
            },
            ("RunFailed", cause) if !given.run.is_empty() => Error::RunFailed {
                status: given.status(),
                error: Box::new(given.error()),
                run: given.run,
                cause,
            },
            ("BudgetExceeded", _) if !given.meter.is_empty() => Error::BudgetExceeded {
                limit: given.limit.parse().unwrap_or_default(),
                used: given.used.parse().unwrap_or_default(),
                meter: given.meter,
            },
            _ => return Error::Raised(Raised(failure)),
        };
        RAISED.with(|r| r.borrow_mut().push((error.to_string(), failure)));
        error
    }
}

impl From<wit::Failure> for Failure {
    fn from(f: wit::Failure) -> Self {
        Failure {
            kind: f.kind,
            message: f.message,
            retryable: f.retryable,
            // The host gives details as JSON it wrote itself.
            details: f
                .details
                .map(|d| serde_json::from_str(&d).expect("the host gives details as JSON")),
        }
    }
}

impl From<Failure> for wit::Failure {
    fn from(f: Failure) -> Self {
        wit::Failure {
            kind: f.kind,
            message: f.message,
            retryable: f.retryable,
            details: f.details.map(|d| d.to_string()),
        }
    }
}

/// An error that fails a step at once, attempts left or not.
#[derive(Debug)]
pub struct Permanent(pub Box<dyn std::error::Error + Send + Sync>);

impl Permanent {
    pub fn new(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(e.into())
    }
}

impl fmt::Display for Permanent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Permanent {}
