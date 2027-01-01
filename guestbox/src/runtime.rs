//! The embedding boundary. A backend owns its environment, session and transport errors.
use serde_json::Value;

use crate::{Error, Failure, Guest, Limits, Running, Script, Turn, World};

/// Start a script in a host-supplied environment. A backend can return an error
/// for unsupported capabilities or limits. A script's own failure appears in its turn.
pub trait Runtime {
    type Environment;
    type Error;
    type Session: Session<Error = Self::Error>;

    fn start(
        &self,
        script: &Script<'_>,
        limits: Limits,
        environment: Self::Environment,
    ) -> Result<(Self::Session, Turn), Self::Error>;
}

/// A live script between turns. Drop the session to release it. A backend error
/// is distinct from the answer to a call and from a failure inside the script.
pub trait Session {
    type Error;

    /// Set the clock observed by the script before resuming it.
    fn set_time(&mut self, time: std::time::SystemTime);
    /// Resume with a new turn budget.
    fn answer(&mut self, id: u32, result: Result<Value, Failure>) -> Result<Turn, Self::Error>;
    /// Resume within the previous budget, for calls the host answers immediately.
    fn answer_within(
        &mut self,
        id: u32,
        result: Result<Value, Failure>,
    ) -> Result<Turn, Self::Error>;
    /// Run a successful script again with its globals. None if it cannot run again.
    fn again(&mut self, input: &Value) -> Result<Option<Turn>, Self::Error>;
}

impl Runtime for Guest {
    type Environment = World;
    type Error = Error;
    type Session = Running;

    fn start(
        &self,
        script: &Script<'_>,
        limits: Limits,
        world: World,
    ) -> Result<(Running, Turn), Error> {
        Guest::start(self, script, limits, world)
    }
}

impl Session for Running {
    type Error = Error;

    fn set_time(&mut self, time: std::time::SystemTime) {
        Running::set_time(self, time);
    }

    fn answer(&mut self, id: u32, result: Result<Value, Failure>) -> Result<Turn, Error> {
        Ok(Running::answer(self, id, result))
    }

    fn answer_within(&mut self, id: u32, result: Result<Value, Failure>) -> Result<Turn, Error> {
        Ok(Running::answer_within(self, id, result))
    }

    fn again(&mut self, input: &Value) -> Result<Option<Turn>, Error> {
        Ok(Running::again(self, input))
    }
}
