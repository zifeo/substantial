use crate::proto::boundary::v1::{CoreError, ErrorKind};
use crate::proto::layout::v1 as layout;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The hint a divergence from the history carries; the core records the failure without it.
pub(crate) const NEW_VERSION: &str = "an incompatible change needs a new version (version=)";

fn version_hint(error: &Failure) -> String {
    if error.kind == "NonDeterminism" {
        format!("; {NEW_VERSION}")
    } else {
        String::new()
    }
}

/// A failure as recorded in a history: a type name, a message, whether a retry may help, and the
/// JSON object of details the core records with the failures it makes, else `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    // § r3sd261h4@vy30s
    pub kind: String,
    pub message: String,
    pub retryable: bool,
    pub details: Option<serde_json::Value>,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

impl TryFrom<layout::Failure> for Failure {
    type Error = Error;

    fn try_from(f: layout::Failure) -> Result<Self> {
        let details = match f.details.as_ref().and_then(|v| v.kind.as_ref()) {
            None => None,
            Some(layout::value::Kind::Json(_)) => Some(serde_json::Value::Object(details(&f)?)),
            Some(other) => {
                return Err(Error::Protocol(format!(
                    "{} with details {other:?}",
                    f.r#type
                )));
            }
        };
        Ok(Self {
            kind: f.r#type,
            message: f.message,
            retryable: f.retryable,
            details,
        })
    }
}

impl From<Failure> for layout::Failure {
    fn from(f: Failure) -> Self {
        Self {
            r#type: f.kind,
            message: f.message,
            retryable: f.retryable,
            details: None,
        }
    }
}

// § rabbgjpb2@vpqwf
/// The errors of I-20 the host raises so far, and the host's own failures around the core.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A step had no attempt left, or failed with a permanent error: `error` names the step,
    /// `cause` is its last attempt's failure, such as `StepTimeout` or `ValueTooLarge`; boxed, so
    /// that every `Result` stays small.
    #[error("{}", .error.message)]
    StepFailed { error: Failure, cause: Box<Failure> },
    /// A call resolved with an error other than a step's: returned by the workflow, it fails the
    /// run with it.
    #[error("{0}")]
    Failed(Failure),
    /// A failure the workflow raises on purpose, [`Error::fail`]: the run ends failed with it.
    #[error("{0}")]
    Fail(Failure),
    /// An error of the workflow's own code, such as an `anyhow::Error` through `?`, of type
    /// `Error`: returned by the workflow, it blocks the run, recording nothing, until a fix of the
    /// code is deployed.
    #[error("{0}")]
    Code(Failure),
    /// The run passed a limit of its history: the core ended it failed with `HistoryTooLarge`,
    /// whatever the code does next.
    #[error("history too large: {0}")]
    HistoryTooLarge(String),
    // § b7wsejcvb@nnjsk
    #[error("cancelled: {0}")]
    Cancelled(String),
    /// The undos of a rollback ran; the run ends failed with this reason.
    #[error("rolled back: {0}")]
    RolledBack(String),
    /// An undo had no attempt left; `step` is the undo's step, `<step>.undo`.
    #[error("undo {step} failed: {error}")]
    UndoFailed { step: String, error: Failure },
    /// Control flow of `continue_as_new` and `iterate`: returned from the workflow, never handled.
    #[error("continued as new")]
    ContinuedAsNew(Continuation),
    // § b7wsejcvb.c@w45bx
    /// `s::heartbeat()` in a step attempt the worker abandoned: past its timeout or its
    /// worker's `shutdown_grace`, its call resolved by a cancel, or its replay dropped. Its outcome
    /// is dropped, so the step may as well return.
    #[error("the step attempt was abandoned")]
    Abandoned,
    // § end b7wsejcvb.c
    // § end b7wsejcvb
    #[error("non-determinism: {0}")]
    NonDeterminism(String),
    #[error("run {run} has ended, {status}")]
    RunEnded {
        run: String,
        status: crate::RunStatus,
    },
    /// A name or id outside the naming rules (I-17), or an input that is not an object.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// The guarded revision has already changed.
    #[error("expected entity revision {expected}, found {actual}")]
    RevisionConflict { expected: u64, actual: u64 },
    /// The entity is still readable but closed to new commands.
    #[error("entity closed")]
    EntityClosed,
    /// The retry window of a dated ID has passed.
    #[error("entity request expired")]
    RequestExpired,
    /// No such chain: it never existed, or it ended and its retention passed.
    #[error("no chain {chain}")]
    RunNotFound { chain: String },
    #[error("id {id} is taken by another workflow, version or input")]
    RunExists { id: String },
    /// `Run::snapshot` of a chain that a worker runs, or `Substantial::import` onto one that a worker
    /// holds, `chain` or a child it waits on.
    #[error("chain {chain} is not at rest: {message}")]
    NotAtRest { chain: String, message: String },
    /// `Substantial::import` of a snapshot that does not go on from the copy of the chain that is
    /// there: nothing was written.
    #[error("import refused: {0}")]
    ImportRefused(Box<crate::client::Apart>),
    /// The run ended failed or cancelled. `cause` is the `StepFailed` cause of the step that
    /// failed it, else `None`; both boxed, so that every `Result` stays small.
    #[error("run {run} {status}: {error}{}", version_hint(.error))]
    RunFailed {
        run: String,
        status: crate::client::RunStatus,
        error: Box<Failure>,
        cause: Option<Box<Failure>>,
    },
    /// The run passed the `limit` of its budget on `meter`, having `used` that much: raised at
    /// every call it was blocked on then and at every later step, start and send. The run ends
    /// failed with it whatever the code does.
    #[error("budget exceeded: {meter} used {used}, over the limit of {limit}")]
    BudgetExceeded {
        meter: String,
        limit: u64,
        used: u64,
    },
    /// `.raise_on_block()` on the `result` of a run whose code is blocked: `error` is what blocks
    /// it, and `retry_at` when a worker tries it again. The run has not ended.
    #[error("run {run} blocked: {error}; tried again at {}", .retry_at.to_rfc3339())]
    RunBlocked {
        run: String,
        error: Box<Failure>,
        retry_at: chrono::DateTime<chrono::Utc>,
    },
    /// A run's `result` or a workflow's `receive` passed its timeout first. `blocked` is the error
    /// of its code that blocks the run a `result` waited for, else `None`.
    #[error("the timeout passed first{}", block_hint(.blocked))]
    WaitTimeout { blocked: Option<Box<Failure>> },
    /// In a test environment: a run waits on something the environment cannot bring, or a
    /// settle cannot end.
    #[error("{0}")]
    Stuck(String),
    /// In a test environment: runs ended failed without the test reading their failure.
    #[error("{0}")]
    Unchecked(String),
    /// A value whose JSON encoding is over the limit of 64 MiB: a step result, an input or a
    /// result, a message, a published value, a loop state.
    #[error("a value of {size} bytes is over the limit of {limit} bytes")]
    ValueTooLarge { size: usize, limit: usize },
    /// The state of an `iterate` loop does not serialize to JSON at a compression.
    #[error("not compressible: {0}")]
    NotCompressible(String),
    /// A step declared with `#[step]` was called outside a workflow.
    #[error("a declared step was called outside a workflow")]
    NotInWorkflow,
    #[error("store error: {0}")]
    StoreError(String),
    #[error("layout error: {0}")]
    LayoutError(String),
    #[error("config error: {0}")]
    ConfigError(String),
    /// A core error other than non-determinism and layout: `INVALID`, `ENDED`, `CORRUPT`.
    #[error("core error {kind:?}: {message}")]
    Core { kind: ErrorKind, message: String },
    /// The core trapped: a bug of the core. Its instance is dropped with every machine in it.
    #[error("core trapped: {0}")]
    Trap(String),
    /// The module could not be loaded: checksum, compilation, missing export.
    #[error("module: {0}")]
    Module(String),
    /// The core answered with a response this host does not expect at that point.
    #[error("unexpected core response: {0}")]
    Protocol(String),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    /// The host's own I/O outside a store, such as listening for signals.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}
// § end rabbgjpb2

impl Error {
    /// The same error, for each wait a dead worker fails; an I/O or JSON error keeps its message.
    pub(crate) fn again(&self) -> Error {
        match self {
            Error::StepFailed { error, cause } => Error::StepFailed {
                error: error.clone(),
                cause: cause.clone(),
            },
            Error::Failed(f) => Error::Failed(f.clone()),
            Error::Fail(f) => Error::Fail(f.clone()),
            Error::Code(m) => Error::Code(m.clone()),
            Error::HistoryTooLarge(m) => Error::HistoryTooLarge(m.clone()),
            Error::Cancelled(r) => Error::Cancelled(r.clone()),
            Error::RolledBack(r) => Error::RolledBack(r.clone()),
            Error::UndoFailed { step, error } => Error::UndoFailed {
                step: step.clone(),
                error: error.clone(),
            },
            Error::ContinuedAsNew(c) => Error::ContinuedAsNew(Continuation {
                workflow: c.workflow.clone(),
                version: c.version,
                input: c.input.clone(),
                state: c.state.clone(),
                highest: c.highest,
            }),
            Error::NonDeterminism(m) => Error::NonDeterminism(m.clone()),
            Error::RunEnded { run, status } => Error::RunEnded {
                run: run.clone(),
                status: *status,
            },
            Error::RevisionConflict { expected, actual } => Error::RevisionConflict {
                expected: *expected,
                actual: *actual,
            },
            Error::EntityClosed => Error::EntityClosed,
            Error::RequestExpired => Error::RequestExpired,
            Error::InvalidArgument(m) => Error::InvalidArgument(m.clone()),
            Error::RunNotFound { chain } => Error::RunNotFound {
                chain: chain.clone(),
            },
            Error::RunExists { id } => Error::RunExists { id: id.clone() },
            Error::NotAtRest { chain, message } => Error::NotAtRest {
                chain: chain.clone(),
                message: message.clone(),
            },
            Error::ImportRefused(apart) => Error::ImportRefused(apart.clone()),
            Error::RunFailed {
                run,
                status,
                error,
                cause,
            } => Error::RunFailed {
                run: run.clone(),
                status: *status,
                error: error.clone(),
                cause: cause.clone(),
            },
            Error::BudgetExceeded { meter, limit, used } => Error::BudgetExceeded {
                meter: meter.clone(),
                limit: *limit,
                used: *used,
            },
            Error::RunBlocked {
                run,
                error,
                retry_at,
            } => Error::RunBlocked {
                run: run.clone(),
                error: error.clone(),
                retry_at: *retry_at,
            },
            Error::WaitTimeout { blocked } => Error::WaitTimeout {
                blocked: blocked.clone(),
            },
            Error::Stuck(m) => Error::Stuck(m.clone()),
            Error::Unchecked(m) => Error::Unchecked(m.clone()),
            Error::ValueTooLarge { size, limit } => Error::ValueTooLarge {
                size: *size,
                limit: *limit,
            },
            Error::NotInWorkflow => Error::NotInWorkflow,
            Error::Abandoned => Error::Abandoned,
            Error::NotCompressible(m) => Error::NotCompressible(m.clone()),
            Error::StoreError(m) => Error::StoreError(m.clone()),
            Error::LayoutError(m) => Error::LayoutError(m.clone()),
            Error::ConfigError(m) => Error::ConfigError(m.clone()),
            Error::Core { kind, message } => Error::Core {
                kind: *kind,
                message: message.clone(),
            },
            Error::Trap(m) => Error::Trap(m.clone()),
            Error::Module(m) => Error::Module(m.clone()),
            Error::Protocol(m) => Error::Protocol(m.clone()),
            Error::Json(e) => Error::Protocol(format!("json: {e}")),
            Error::Io(e) => Error::Io(std::io::Error::new(e.kind(), e.to_string())),
        }
    }

    /// A failure the workflow raises on purpose: returned, the run ends failed with `kind` as its
    /// error type.
    pub fn fail(kind: impl Into<String>, message: impl Into<String>) -> Self {
        Error::Fail(Failure {
            kind: kind.into(),
            message: message.into(),
            retryable: false,
            details: None,
        })
    }
}

/// An `anyhow::Error` holding an [`Error`] gives it back, so that control flow survives `?`;
/// any other is an error of the code, of type `Error` with its message and causes.
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        // § r3sd261h4.c@0pf1p
        match e.downcast::<Error>() {
            Ok(e) => e,
            Err(e) => Error::Code(Failure {
                kind: "Error".into(),
                message: format!("{e:#}"),
                retryable: false,
                details: None,
            }),
        }
    }
}

impl From<CoreError> for Error {
    fn from(e: CoreError) -> Self {
        match e.kind() {
            ErrorKind::NonDeterminism => Error::NonDeterminism(e.message),
            ErrorKind::Layout => Error::LayoutError(e.message),
            ErrorKind::ValueTooLarge => value_too_large(&e.message),
            kind => Error::Core {
                kind,
                message: e.message,
            },
        }
    }
}

fn block_hint(blocked: &Option<Box<Failure>>) -> String {
    match blocked {
        Some(error) => format!(": the run is blocked, {error}"),
        None => String::new(),
    }
}

/// What the next run of the chain starts with.
#[derive(Debug)]
pub struct Continuation {
    pub(crate) workflow: Option<String>,
    /// The version of `workflow`, given only with it.
    pub(crate) version: Option<u32>,
    pub(crate) input: Vec<u8>,
    pub(crate) state: Option<Vec<u8>>,
    /// Without `workflow`: into the highest version of the run's workflow the worker serves.
    pub(crate) highest: bool,
}

/// `<what> is <size> bytes, over the limit of <limit> bytes`, as the core refuses a value.
fn value_too_large(message: &str) -> Error {
    let parsed = message
        .strip_suffix(" bytes")
        .and_then(|m| m.split_once(" bytes, over the limit of "))
        .and_then(|(head, limit)| Some((head.rsplit_once(" is ")?.1, limit)))
        .and_then(|(size, limit)| Some((size.parse().ok()?, limit.parse().ok()?)));
    match parsed {
        Some((size, limit)) => Error::ValueTooLarge { size, limit },
        None => Error::Protocol(format!("ValueTooLarge as {message:?}")),
    }
}

impl From<layout::Failure> for Error {
    fn from(f: layout::Failure) -> Self {
        match f.r#type.as_str() {
            "RunFailed" => run_failed(f),
            "StepFailed" => step_failed(f),
            "RunNotFound" => match details::<RunDetails>(&f) {
                Ok(d) => Error::RunNotFound { chain: d.run },
                Err(e) => e,
            },
            "RunEnded" => match details::<EndedDetails>(&f) {
                Ok(d) => Error::RunEnded {
                    run: d.run,
                    status: d.status,
                },
                Err(e) => e,
            },
            "WaitTimeout" => Error::WaitTimeout { blocked: None },
            "BudgetExceeded" => match details::<BudgetDetails>(&f) {
                Ok(d) => match (d.limit.parse(), d.used.parse()) {
                    (Ok(limit), Ok(used)) => Error::BudgetExceeded {
                        meter: d.meter,
                        limit,
                        used,
                    },
                    _ => Error::Protocol(format!("BudgetExceeded details {d:?}")),
                },
                Err(e) => e,
            },
            _ => match Failure::try_from(f) {
                Ok(f) => Error::Failed(f),
                Err(e) => e,
            },
        }
    }
}

fn details<T: serde::de::DeserializeOwned>(f: &layout::Failure) -> Result<T> {
    match f.details.as_ref().and_then(|v| v.kind.as_ref()) {
        Some(layout::value::Kind::Json(bytes)) => serde_json::from_slice(bytes)
            .map_err(|e| Error::Protocol(format!("{} details: {e}", f.r#type))),
        other => Err(Error::Protocol(format!(
            "{} with details {other:?}",
            f.r#type
        ))),
    }
}

/// The details of a workflow's send refused: the chain it sent to.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RunDetails {
    run: String,
}

/// The details of a `BudgetExceeded`, its amounts as decimal strings.
#[derive(Debug, serde::Deserialize)]
struct BudgetDetails {
    meter: String,
    limit: String,
    used: String,
}

#[derive(serde::Deserialize)]
struct EndedDetails {
    run: String,
    status: crate::RunStatus,
}

/// The details of a `StepFailed`: the last attempt's failure.
#[derive(serde::Deserialize)]
struct StepFailedDetails {
    error: FailureDetails,
}

fn step_failed(f: layout::Failure) -> Error {
    let d = match details::<StepFailedDetails>(&f) {
        Ok(d) => d,
        Err(e) => return e,
    };
    match Failure::try_from(f) {
        Ok(error) => Error::StepFailed {
            error,
            cause: Box::new(d.error.into()),
        },
        Err(e) => e,
    }
}

/// The details of a child's `RunFailed`, as the core resolves its result.
#[derive(serde::Deserialize)]
struct RunFailedDetails {
    run: String,
    status: String,
    error: Option<FailureDetails>,
    reason: Option<String>,
}

#[derive(serde::Deserialize)]
struct FailureDetails {
    r#type: String,
    message: String,
    retryable: bool,
    details: Option<serde_json::Map<String, serde_json::Value>>,
}

impl From<FailureDetails> for Failure {
    fn from(d: FailureDetails) -> Self {
        Self {
            kind: d.r#type,
            message: d.message,
            retryable: d.retryable,
            details: d.details.map(serde_json::Value::Object),
        }
    }
}

fn run_failed(f: layout::Failure) -> Error {
    let d = match details::<RunFailedDetails>(&f) {
        Ok(d) => d,
        Err(e) => return e,
    };
    let (status, error, cause) = match (d.status.as_str(), d.error, d.reason) {
        ("failed", Some(e), _) => {
            let e = Failure::from(e);
            let cause = run_failed_cause(&e.kind, e.details.clone());
            (crate::client::RunStatus::Failed, e, cause)
        }
        ("cancelled", _, Some(reason)) => (
            crate::client::RunStatus::Cancelled,
            Failure {
                kind: "Cancelled".into(),
                message: reason,
                retryable: false,
                details: None,
            },
            None,
        ),
        (status, ..) => return Error::Protocol(format!("RunFailed of {} as {status}", d.run)),
    };
    Error::RunFailed {
        run: d.run,
        status,
        error: Box::new(error),
        cause,
    }
}

/// The cause of a run failed with `kind`: a `StepFailed`'s wraps it in its details, but one that the
/// code raised under that name, which has none.
pub(crate) fn run_failed_cause(
    kind: &str,
    details: Option<serde_json::Value>,
) -> Option<Box<Failure>> {
    // § one r3sd261h4.a@406ks
    let details = details.filter(|_| kind == "StepFailed")?;
    let wrapped = serde_json::from_value::<StepFailedDetails>(details).ok()?;
    Some(Box::new(wrapped.error.into()))
}

/// A `StepFailed`'s failure as a run ends with it, its cause in its details as the core writes
/// them, for a client's `RunFailed` to read.
pub(crate) fn step_failed_end(error: &Failure, cause: &Failure) -> layout::Failure {
    let details = serde_json::json!({
        "error": { "type": cause.kind, "message": cause.message, "retryable": cause.retryable }
    });
    layout::Failure {
        details: Some(layout::Value {
            kind: Some(layout::value::Kind::Json(details.to_string().into_bytes())),
        }),
        ..error.clone().into()
    }
}
