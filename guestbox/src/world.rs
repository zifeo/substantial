//! What an embedder gives a script beside its calls: bounds, a time, a chance, and functions.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use serde_json::Value;

use crate::turn::Failure;

/// The bounds of a script.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The memory it may hold, its engine's included, in bytes.
    pub memory: usize,
    /// How long it may compute between two answers, in processor time.
    pub compute: Duration,
    /// How long the text of one turn may be, in bytes: its calls, its lines and its end.
    pub text: usize,
}

type Function = Arc<dyn Fn(Vec<Value>) -> Result<Value, Failure> + Send + Sync>;

/// What a script reads of the world. Two runs given the same read the same.
#[derive(Clone, Default)]
pub struct World {
    pub(crate) time: Option<SystemTime>,
    pub(crate) seed: Option<[u8; 32]>,
    pub(crate) variables: BTreeMap<String, String>,
    functions: BTreeMap<String, Function>,
}

impl World {
    // § vmfvkxbj3@jnrye
    /// Gives the time that the script reads, until
    /// [`Running::set_time`](crate::Running::set_time) moves it.
    #[must_use]
    pub fn time(mut self, time: SystemTime) -> Self {
        self.time = Some(time);
        self
    }

    /// Gives what the script's random numbers are drawn from.
    #[must_use]
    pub fn seed(mut self, seed: [u8; 32]) -> Self {
        self.seed = Some(seed);
        self
    }

    /// Gives the script the variable `name` of its environment, which its language reads as it does
    /// one of a process.
    #[must_use]
    pub fn variable(mut self, name: &str, value: &str) -> Self {
        self.variables.insert(name.to_owned(), value.to_owned());
        self
    }
    // § end vmfvkxbj3

    /// Adds a function that answers the script at once. It runs again when the script is
    /// replayed, so the same arguments give the same value.
    #[must_use]
    pub fn function(
        mut self,
        name: &str,
        f: impl Fn(Vec<Value>) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Self {
        self.functions.insert(name.to_owned(), Arc::new(f));
        self
    }

    pub(crate) fn names(&self) -> Vec<&str> {
        self.functions.keys().map(String::as_str).collect()
    }

    pub(crate) fn find(&self, name: &str) -> Option<Function> {
        self.functions.get(name).cloned()
    }
}

impl std::fmt::Debug for World {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("World")
            .field("time", &self.time)
            .field("seed", &self.seed.is_some())
            .field("variables", &self.variables.keys())
            .field("functions", &self.names())
            .finish()
    }
}
