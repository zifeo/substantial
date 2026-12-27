//! A value shared by a workflow's handlers and predicates, as in the Rust host.

use std::cell::RefCell;
use std::rc::Rc;

/// A value that handlers update and predicates read: `Var::new(v)`, then
/// `c.handle(name, var.handler(|v, msg| ..))` and `c.wait_until(var.check(|v| ..))`.
#[derive(Default)]
pub struct Var<T>(Rc<RefCell<T>>);

impl<T> Clone for Var<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: 'static> Var<T> {
    pub fn new(value: T) -> Self {
        Self(Rc::new(RefCell::new(value)))
    }

    /// A handler for `c.handle` and `Handlers::on`: `f` gets the value and the message.
    pub fn handler<M>(&self, mut f: impl FnMut(&mut T, M) + 'static) -> impl FnMut(M) + 'static {
        let var = self.clone();
        move |m| f(&mut var.0.borrow_mut(), m)
    }

    /// A predicate for `c.wait_until`.
    pub fn check(&self, f: impl Fn(&T) -> bool + 'static) -> impl Fn() -> bool + 'static {
        let var = self.clone();
        move || f(&var.0.borrow())
    }

    /// A copy of the value.
    pub fn get(&self) -> T
    where
        T: Clone,
    {
        self.0.borrow().clone()
    }

    /// `f` of the value, for a read without a copy.
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        f(&self.0.borrow())
    }
}
