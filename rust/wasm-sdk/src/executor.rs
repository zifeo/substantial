//! The executor of a Wasm workflow: it polls the workflow, then waits on every call still pending, as the
//! Rust host polls its own code to quiescence.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::__bindings::substantial::wasm::context as wit;

/// A call made and not yet taken, with the waker of the future awaiting it.
struct Live {
    call: Rc<wit::Call>,
    waker: Waker,
    /// A `wait` answered it ended, and its future has not taken it yet.
    ended: bool,
}

thread_local! {
    /// Every call made and not taken, by the order it was made in. A combinator polls only the
    /// futures it was woken for, so a call stays here from its first poll until its future takes
    /// it or drops, not only while the last poll saw it.
    static LIVE: RefCell<BTreeMap<u64, Live>> = const { RefCell::new(BTreeMap::new()) };
    static NEXT: Cell<u64> = const { Cell::new(0) };
    /// The conditions of the `wait_until` calls awaited, by call, until each holds.
    static CONDITIONS: RefCell<BTreeMap<u64, Rc<dyn Fn() -> bool>>> =
        const { RefCell::new(BTreeMap::new()) };
    /// The handlers the code bound, by the number of their `handle`.
    static HANDLERS: RefCell<BTreeMap<u32, Vec<(String, Handler)>>> =
        const { RefCell::new(BTreeMap::new()) };
}

/// A handler of one message name, given its value as JSON; an error says why it cannot take it.
pub(crate) type Handler = Box<dyn FnMut(&str) -> Result<(), String>>;

/// Binds `handlers`, and hands them the messages consumed so far.
pub(crate) fn bind(handlers: Vec<(String, Handler)>) -> crate::Result<()> {
    let names: Vec<String> = handlers.iter().map(|(name, _)| name.clone()).collect();
    let bound = wit::handle(&names).map_err(crate::Error::from)?;
    HANDLERS.with(|h| h.borrow_mut().insert(bound, handlers));
    deliver()
}

/// Hands each message consumed since the last time to its handler, in order.
fn deliver() -> crate::Result<()> {
    if HANDLERS.with(|h| h.borrow().is_empty()) {
        return Ok(());
    }
    // § one .:mnzvwcyf2@p6vcn
    for m in wit::delivered() {
        // Out of the registry while they run: a handler may bind others.
        let Some(mut handlers) = HANDLERS.with(|h| h.borrow_mut().remove(&m.handlers)) else {
            continue;
        };
        let handler = handlers.iter_mut().find(|(name, _)| *name == m.name);
        let taken = handler.map_or(Ok(()), |(_, handler)| handler(&m.value));
        HANDLERS.with(|h| h.borrow_mut().insert(m.handlers, handlers));
        if let Err(why) = taken {
            wit::refuse(&m.name, &m.id, &why);
            return Err(crate::Error::fail("MessageDecode", why));
        }
    }
    Ok(())
}

/// A call of a verb, made when first polled so that calls reach the host in the code's order.
pub(crate) struct Calling {
    make: Option<Box<dyn FnOnce() -> wit::Call>>,
    call: Option<(u64, Rc<wit::Call>)>,
    condition: Option<Rc<dyn Fn() -> bool>>,
}

impl Calling {
    pub(crate) fn new(make: impl FnOnce() -> wit::Call + 'static) -> Self {
        Self {
            make: Some(Box::new(make)),
            call: None,
            condition: None,
        }
    }

    /// The wait of `make` for `condition`, looked at each time the code comes to wait.
    pub(crate) fn until(
        make: impl FnOnce() -> wit::Call + 'static,
        condition: impl Fn() -> bool + 'static,
    ) -> Self {
        let mut wait = Self::new(make);
        wait.condition = Some(Rc::new(condition));
        wait
    }
}

impl Future for Calling {
    type Output = Result<String, wit::Raised>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // § .:gtezqzzdn.a@mxrxk
        if let Some(make) = self.make.take() {
            let id = NEXT.with(|n| n.replace(n.get() + 1));
            self.call = Some((id, Rc::new(make())));
            if let Some(condition) = self.condition.take() {
                CONDITIONS.with(|c| c.borrow_mut().insert(id, condition));
            }
        }
        // § end .:gtezqzzdn.a
        let (id, call) = self.call.clone().expect("a call polled after it ended");
        match call.take() {
            Some(ended) => {
                self.call = None;
                LIVE.with(|l| l.borrow_mut().remove(&id));
                CONDITIONS.with(|c| c.borrow_mut().remove(&id));
                Poll::Ready(ended)
            }
            None => {
                let waker = cx.waker().clone();
                LIVE.with(|l| match l.borrow_mut().entry(id) {
                    std::collections::btree_map::Entry::Occupied(mut live) => {
                        live.get_mut().waker = waker;
                    }
                    std::collections::btree_map::Entry::Vacant(free) => {
                        free.insert(Live {
                            call,
                            waker,
                            ended: false,
                        });
                    }
                });
                Poll::Pending
            }
        }
    }
}

impl Drop for Calling {
    fn drop(&mut self) {
        if let Some((id, _)) = &self.call {
            // A thread local may be gone at the thread's end, when nothing waits any more.
            let _ = LIVE.try_with(|l| l.borrow_mut().remove(id));
            let _ = CONDITIONS.try_with(|c| c.borrow_mut().remove(id));
        }
    }
}

/// Tells the host of each condition that now holds; whether some do not yet.
fn look_at_conditions(pending: &[(u64, Rc<wit::Call>)]) -> bool {
    // Out of the registry while they run: a condition may drop a call.
    let conditions: Vec<_> = CONDITIONS.with(|c| {
        let conditions = c.borrow();
        conditions.iter().map(|(id, f)| (*id, f.clone())).collect()
    });
    let mut left = false;
    for (id, condition) in conditions {
        match pending.iter().find(|(of, _)| *of == id) {
            Some((_, call)) if condition() => {
                wit::hold(call);
                CONDITIONS.with(|c| c.borrow_mut().remove(&id));
            }
            _ => left = true,
        }
    }
    left
}

/// Runs `future` to its end, blocking in the host's `wait` whenever it waits on calls.
///
/// # Panics
///
/// When `future` waits on something other than a call, which nothing would ever end.
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        // The calls a `wait` already answered ended are left out: their futures were woken and
        // will take them when polled, and waiting on them would answer at once.
        let pending: Vec<(u64, Rc<wit::Call>)> = LIVE.with(|l| {
            (l.borrow().iter())
                .filter(|(_, live)| !live.ended)
                .map(|(id, live)| (*id, live.call.clone()))
                .collect()
        });
        assert!(
            !pending.is_empty(),
            "the code awaits something other than a call of its context, which nothing would end"
        );
        let looks = look_at_conditions(&pending) || HANDLERS.with(|h| !h.borrow().is_empty());
        let calls: Vec<&wit::Call> = pending.iter().map(|(_, call)| &**call).collect();
        // § .:gtezqzzdn@cw3xm
        let ended = match looks {
            true => wit::wait_or_heard(&calls),
            false => wit::wait(&calls),
        };
        // One refused blocks the run, which drops the code where it is.
        let _ = deliver();
        for i in ended {
            let id = pending[i as usize].0;
            // Woken once the registry is released: a waker may poll or drop a call re-entrantly.
            let waker = LIVE.with(|l| {
                let mut live = l.borrow_mut();
                let live = live.get_mut(&id)?;
                live.ended = true;
                Some(live.waker.clone())
            });
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        // § end .:gtezqzzdn
    }
}
