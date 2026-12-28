//! Handlers bound to a run's messages (I-9).

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::de::{DeserializeOwned, IgnoredAny};

use super::context::Context;
use super::decode;
use super::scheduler::Handler;
use super::step::failure;
use crate::error::{Error, Failure, Result};
use crate::names::check_name;
use crate::proto::boundary::v1::{self as b, call::Call, called::Called};

fn undecoded(m: &b::Message, why: &str) -> Failure {
    message_decode(&m.name, &m.id, why)
}

/// The failure of a message that its handler cannot take.
pub(crate) fn message_decode(name: &str, id: &str, why: &str) -> Failure {
    failure(
        "MessageDecode",
        format!("message {name:?} {id}: {why}"),
        false,
    )
}

fn handler<T, F>(mut f: F) -> Handler
where
    T: DeserializeOwned,
    F: FnMut(T) + Send + 'static,
{
    // § aeby9bgqd.d@1mvkt
    Box::new(move |m: &b::Message| {
        let failed = |why: String| undecoded(m, &why);
        let value = decode(m.value.clone()).map_err(|e| failed(e.to_string()))?;
        catch_unwind(AssertUnwindSafe(|| f(value))).map_err(|panic| {
            let message = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("a panic without a message");
            failed(format!("the handler panicked: {message}"))
        })
    })
}

/// Handlers of several message names, bound together by [`Context::handle_all`].
#[derive(Default)]
pub struct Handlers(Vec<(String, Handler)>);

impl Handlers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `f`, a runner's own handler of `name`: what it refuses blocks the run.
    #[cfg(any(feature = "luau-runner", feature = "wasm-runner"))]
    pub(crate) fn of_code(
        mut self,
        name: &str,
        mut f: impl FnMut(&str, serde_json::Value) -> std::result::Result<(), Failure> + Send + 'static,
    ) -> Self {
        let h: Handler = Box::new(move |m: &b::Message| {
            let value = decode(m.value.clone()).map_err(|e| undecoded(m, &e.to_string()))?;
            f(&m.id, value)
        });
        self.0.push((name.to_owned(), h));
        self
    }

    /// Adds `f` as the handler of `name`; a message whose value does not decode as a `T`, or a
    /// panic of `f`, blocks the run with `MessageDecode`.
    pub fn on<T, F>(mut self, name: &str, f: F) -> Self
    where
        T: DeserializeOwned,
        F: FnMut(T) + Send + 'static,
    {
        self.0.push((name.to_owned(), handler(f)));
        self
    }
}

impl Context {
    /// Binds `f` to the messages of `name`: every one consumed so far, in order, then each new one.
    /// A message whose value does not decode as a `T`, or a panic of `f`, blocks the run with
    /// `MessageDecode`.
    pub fn handle<T, F>(&self, name: &str, f: F) -> Result<()>
    where
        T: DeserializeOwned,
        F: FnMut(T) + Send + 'static,
    {
        self.handle_all(Handlers::new().on(name, f))
    }

    /// Binds every handler of `handlers` at once: the messages of their names consumed so far, in
    /// the order they arrived across names, then each new one.
    pub fn handle_all(&self, handlers: Handlers) -> Result<()> {
        self.bind(handlers, false)
    }

    /// Has `f` called at each message of `name`, which stays unread: a compression carries it to
    /// the next run unless a `receive` took it.
    pub(super) fn count(&self, name: &str, mut f: impl FnMut() + Send + 'static) -> Result<()> {
        self.bind(Handlers::new().on(name, move |_: IgnoredAny| f()), true)
    }

    fn bind(&self, handlers: Handlers, counts: bool) -> Result<()> {
        let Handlers(mut handlers) = handlers;
        let names: Vec<String> = handlers.iter().map(|(n, _)| n.clone()).collect();
        for name in &names {
            check_name("message name", name)?;
        }
        let mut seen = HashSet::new();
        if let Some(name) = names.iter().find(|name| !seen.insert(*name)) {
            return Err(Error::InvalidArgument(format!(
                "{name:?} is handled twice in one handle_all"
            )));
        }
        let call = Call::Bind(b::call::Bind { names, counts });
        let past = match self.shared.call(call)? {
            Called::Messages(m) => m.messages,
            other => return Err(Error::Protocol(format!("bind answered {other:?}"))),
        };
        // § aeby9bgqd@edf4d
        for m in &past {
            let (_, h) = handlers
                .iter_mut()
                .find(|(n, _)| *n == m.name)
                .ok_or_else(|| Error::Protocol(format!("bind answered message {:?}", m.name)))?;
            if let Err(f) = h(m) {
                self.shared.fail_code(f.clone());
                return Err(Error::Failed(f));
            }
        }
        for (name, h) in handlers {
            self.shared.add_handler(name, h);
        }
        // § end aeby9bgqd
        Ok(())
    }
}
