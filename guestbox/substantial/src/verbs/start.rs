//! The start of a child, and a workflow known by its name alone.

use std::future::ready;
use std::sync::Arc;

use serde_json::Value;
use substantial::{Budget, Context, Result, Workflow};

use super::args::{Args, invalid};
use super::verb;
use crate::drive::{Shared, Waits};

/// A workflow known by its name alone.
pub(super) fn named(name: &str, version: Option<u32>) -> Workflow<Value> {
    let known = Workflow::new(name, |_: Context, _: Value| ready(Ok(Value::Null)));
    match version {
        Some(version) => known.with_version(version),
        None => known,
    }
}

pub(super) fn checked(name: &str) -> Result<()> {
    // `Workflow::new` panics for a name outside the rules, and this one is the script's.
    let right = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b);
    let right = (1..=100).contains(&name.len()) && name.bytes().all(right);
    match right && name != "." && name != ".." && !name.starts_with("substantial.") {
        true => Ok(()),
        false => Err(invalid(format!(
            "workflow name {name:?} must match [a-z0-9._-]{{1,100}}, . and .. excepted, and not \
             start with substantial."
        ))),
    }
}

#[derive(serde::Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Start {
    id: Option<String>,
    version: Option<u32>,
    budget: Option<std::collections::BTreeMap<String, u64>>,
    abandon: bool,
}

pub(super) fn start(shared: &Arc<Shared>, args: &mut Args) -> Result<Waits> {
    let (name, input): (String, _) = (args.next("the workflow")?, args.value());
    let options: Option<Start> = args.next("the options")?;
    let options = options.unwrap_or_default();
    checked(&name)?;
    let mut child = shared.ctx.start(&named(&name, options.version), input);
    if let Some(id) = &options.id {
        child = child.id(id);
    }
    if let Some(budget) = options.budget {
        child = child.budget(budget.into_iter().collect::<Budget>());
    }
    if options.abandon {
        child = child.abandon();
    }
    let held = shared.clone();
    Ok(verb(async move { Ok(held.keeps(child.await?)) }))
}
