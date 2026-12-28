//! A verb of the host that calls the code back, such as `iterate`, whose body is the script's: the
//! script asks for each turn, and says when it is done.
//!
//! No channel of a runtime is between the two: the replay takes a poll that gives nothing for a run
//! that rests, and a channel gives nothing too once its task spent its share of the thread.

use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context as Task, Poll};

use futures_util::future::BoxFuture;
use serde_json::Value;
use substantial::{Error, Result};

/// What one side left for the other to take.
struct Between<T> {
    turn: Option<Value>,
    answer: Option<T>,
}

type Slots<T> = Arc<Mutex<Between<T>>>;

fn lock<T>(slots: &Slots<T>) -> MutexGuard<'_, Between<T>> {
    slots.lock().expect("never poisoned")
}

/// The end that a body of the host's holds.
pub(crate) struct Inside<T>(Slots<T>);

impl<T> Inside<T> {
    /// Gives the script `value` and waits for what it says of it.
    pub(crate) async fn turn(&self, value: Value) -> T {
        lock(&self.0).turn = Some(value);
        // The drive polls the verb again after each answer it leaves.
        poll_fn(|_| match lock(&self.0).answer.take() {
            Some(answer) => Poll::Ready(answer),
            None => Poll::Pending,
        })
        .await
    }
}

/// A verb under way whose body is the script's.
pub(crate) struct Loop<T> {
    verb: BoxFuture<'static, Result<Value>>,
    slots: Slots<T>,
    over: bool,
}

impl<T: Send + 'static> Loop<T> {
    pub(crate) fn new<F>(verb: impl FnOnce(Inside<T>) -> F) -> Self
    where
        F: Future<Output = Result<Value>> + Send + 'static,
    {
        let slots = Arc::new(Mutex::new(Between {
            turn: None,
            answer: None,
        }));
        Self {
            verb: Box::pin(verb(Inside(slots.clone()))),
            slots,
            over: false,
        }
    }

    /// Answers the turn under way.
    pub(crate) fn answer(&self, answer: T) {
        lock(&self.slots).answer = Some(answer);
    }

    /// Whether its verb ended, so that no turn comes.
    pub(crate) fn is_over(&self) -> bool {
        self.over
    }

    /// The next turn's value, or what the verb ended with: its value or its error.
    pub(crate) fn poll_turn(&mut self, cx: &mut Task<'_>) -> Poll<Result<Value>> {
        if self.over {
            return Poll::Ready(Err(Error::InvalidArgument("the loop has ended".into())));
        }
        if let Poll::Ready(ended) = self.verb.as_mut().poll(cx) {
            self.over = true;
            return Poll::Ready(ended);
        }
        match lock(&self.slots).turn.take() {
            Some(value) => Poll::Ready(Ok(value)),
            None => Poll::Pending,
        }
    }
}
