//! Handlers bound to a run's messages, as in the Rust host.

use serde::de::DeserializeOwned;

use crate::context::Context;
use crate::error::Result;
use crate::executor::{Handler, bind};

/// Handlers of several message names, bound together by [`Context::handle_all`].
#[derive(Default)]
pub struct Handlers(Vec<(String, Handler)>);

impl Handlers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `f` as the handler of `name`; a message whose value does not decode as a `T` blocks the
    /// run with `MessageDecode`.
    pub fn on<T, F>(mut self, name: &str, mut f: F) -> Self
    where
        T: DeserializeOwned,
        F: FnMut(T) + 'static,
    {
        let handler: Handler = Box::new(move |value| {
            f(serde_json::from_str(value).map_err(|e| e.to_string())?);
            Ok(())
        });
        self.0.push((name.to_owned(), handler));
        self
    }
}

impl Context {
    /// Binds `f` to the messages of `name`: every one consumed so far, in order, then each new one.
    /// A message whose value does not decode as a `T` blocks the run with `MessageDecode`.
    pub fn handle<T, F>(&self, name: &str, f: F) -> Result<()>
    where
        T: DeserializeOwned,
        F: FnMut(T) + 'static,
    {
        self.handle_all(Handlers::new().on(name, f))
    }

    /// Binds every handler of `handlers` at once: the messages of their names consumed so far, in
    /// the order they arrived across names, then each new one.
    pub fn handle_all(&self, handlers: Handlers) -> Result<()> {
        bind(handlers.0)
    }
}
