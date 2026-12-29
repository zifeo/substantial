//! What crosses between a script and its embedder.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A script and what it starts with.
#[derive(Clone, Debug, Serialize)]
pub struct Script<'a> {
    /// The file its errors name.
    pub name: &'a str,
    pub source: &'a str,
    pub input: &'a Value,
    /// The names of the calls it may make, which its embedder answers later.
    pub calls: &'a [&'a str],
    /// Further modules it may import, by name, from their sources.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub modules: BTreeMap<&'a str, &'a str>,
}

/// A call of a script, waiting for its embedder's answer.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Call {
    pub id: u32,
    pub name: String,
    pub args: Vec<Value>,
    /// The line of the script that makes it.
    #[serde(default)]
    pub line: Option<u32>,
}

/// A failure given to a script as an answer, which it can catch.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Failure {
    pub kind: String,
    pub message: String,
    /// More about it, which the script reads as `details`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl Failure {
    pub fn new(kind: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            message: message.into(),
            details: None,
        }
    }
}

/// What a script said in one turn: it waits on its calls when `end` is `None`.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct Turn {
    // § one qxt22jdjp@kpbds
    #[serde(default)]
    pub calls: Vec<Call>,
    // § one qa8xwrndm@2rfyq
    /// The calls it cancelled: their answers are no longer awaited.
    #[serde(default)]
    pub dropped: Vec<u32>,
    /// The lines it printed, those before a bound ended it too.
    #[serde(skip)]
    pub printed: Vec<String>,
    #[serde(default)]
    pub end: Option<End>,
}

/// How a script ended.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum End {
    Done(Value),
    // § one vzwgkqdvr@7bn4z
    /// An error of the script, or the failure of the call `call` that it did not catch.
    Failed {
        #[serde(default)]
        call: Option<u32>,
        error: Raised,
    },
    // § one y7tw4rvkk@er0fr
    /// A bound ended it, whatever it wrote to catch errors. `line` is where, for a language whose
    /// engine tells it.
    #[serde(skip)]
    Stopped {
        bound: Bound,
        line: Option<u32>,
    },
}

/// An error as it left a script.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Raised {
    pub kind: String,
    pub message: String,
    #[serde(default)]
    pub line: Option<u32>,
}

/// The bound that ended a script.
#[derive(Clone, Debug, PartialEq)]
pub enum Bound {
    Memory,
    Compute,
    Stack,
    /// What it gave in one turn.
    Text,
    /// The engine inside the sandbox gave up, and what it said. The program around it is sound.
    Engine(String),
}

impl Turn {
    pub(crate) fn stopped(bound: Bound) -> Self {
        Self {
            end: Some(End::Stopped { bound, line: None }),
            ..Self::default()
        }
    }
}
