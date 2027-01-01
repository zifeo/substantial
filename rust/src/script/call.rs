//! What a kit's steps and functions are made of: Rust functions of up to six JSON arguments.

use std::future::Future;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::contract::{Contract, Scalar};
use crate::workflow::scheduler::StepBody;
use crate::workflow::{outcome, to_json};

/// A step, given its arguments: what its attempts run, or why it does not take them.
pub(super) type Body = Arc<dyn Fn(Vec<Value>) -> Result<StepBody, String> + Send + Sync>;
/// A plain function, given its arguments.
pub(super) type Call = Arc<dyn Fn(Vec<Value>) -> Result<Value, String> + Send + Sync>;

mod sealed {
    /// The functions of a step, apart from its trait, which users name.
    pub trait Step<M> {
        /// How many arguments it takes.
        const TAKES: usize;

        fn contract() -> super::Contract;

        fn body(self) -> super::Body;
    }

    pub trait Plain<M> {
        fn call(self) -> super::Call;
    }
}
pub(super) use sealed::{Plain, Step};

/// An async function a [`Kit`](super::Kit) takes as a step: of up to six arguments that
/// deserialize, to a `Result` whose value serializes. `M` is its signature, which is inferred.
#[allow(private_bounds)]
pub trait StepFunction<M>: Step<M> {}
impl<M, F: Step<M>> StepFunction<M> for F {}

/// A function a [`Kit`](super::Kit) takes as a plain one: of up to six arguments that
/// deserialize, to a `Result` whose value serializes. `M` is its signature, which is inferred.
#[allow(private_bounds)]
pub trait Function<M>: Plain<M> {}
impl<M, F: Plain<M>> Function<M> for F {}

/// Reads the argument `i`, counted from zero, `null` when missing.
fn argument<A: DeserializeOwned>(args: &mut [Value], i: usize) -> Result<A, String> {
    let given = args.get_mut(i).map_or(Value::Null, Value::take);
    serde_json::from_value(given).map_err(|e| format!("argument {}: {e}", i + 1))
}

fn check_count(args: &[Value], takes: usize) -> Result<(), String> {
    match args.len() > takes {
        true => Err(format!(
            "{} arguments given, {takes} at most taken",
            args.len()
        )),
        false => Ok(()),
    }
}

macro_rules! functions {
    ($takes:literal $(, $a:ident $i:literal)*) => {
        impl<F, Fut, T, E, $($a),*> Step<fn($($a),*) -> Fut> for F
        where
            F: Fn($($a),*) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = Result<T, E>> + Send + 'static,
            T: Serialize + Send + 'static,
            E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
            $($a: DeserializeOwned + Clone + Send + Sync + 'static,)*
        {
            const TAKES: usize = $takes;

            fn contract() -> Contract {
                // § jykpjtmsh@4g54j
                Contract::new(vec![$(Scalar::of::<$a>()),*], Scalar::of::<T>())
            }

            #[allow(non_snake_case, unused_mut)]
            fn body(self) -> Body {
                let f = Arc::new(self);
                Arc::new(move |mut args: Vec<Value>| {
                    check_count(&args, $takes)?;
                    $(let $a: $a = argument(&mut args, $i)?;)*
                    let f = f.clone();
                    let attempt: StepBody =
                        Arc::new(move || Box::pin(outcome(f($($a.clone()),*))));
                    Ok(attempt)
                })
            }
        }

        impl<F, T, E, $($a),*> Plain<fn($($a),*) -> T> for F
        where
            F: Fn($($a),*) -> Result<T, E> + Send + Sync + 'static,
            T: Serialize,
            E: Into<Box<dyn std::error::Error + Send + Sync>>,
            $($a: DeserializeOwned,)*
        {
            #[allow(non_snake_case, unused_mut)]
            fn call(self) -> Call {
                Arc::new(move |mut args: Vec<Value>| {
                    check_count(&args, $takes)?;
                    $(let $a: $a = argument(&mut args, $i)?;)*
                    let value = self($($a),*).map_err(|e| e.into().to_string())?;
                    let json = to_json(&value).map_err(|e| e.to_string())?;
                    serde_json::from_slice(&json).map_err(|e| e.to_string())
                })
            }
        }
    };
}

functions!(0);
functions!(1, A 0);
functions!(2, A 0, B 1);
functions!(3, A 0, B 1, C 2);
functions!(4, A 0, B 1, C 2, D 3);
functions!(5, A 0, B 1, C 2, D 3, G 4);
functions!(6, A 0, B 1, C 2, D 3, G 4, H 5);
