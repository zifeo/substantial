//! The functions that answer a script at once.

use std::sync::Arc;

use guestbox::World;
use serde_json::{Value, json};

use super::{Args, invalid};
use crate::error::Result;
use crate::script::Loaded;
use crate::script::drive::Shared;
use crate::workflow::Handlers;

/// The functions of the preludes, beside those of the kit.
const OWN: [(&str, Own); 8] = [
    ("chain", |shared, _| Ok(shared.ctx.chain().into())),
    ("delivered", |shared, _| {
        // Those that came as the handlers were bound, for a script that goes on only once they ran.
        Ok(shared.state().messages.drain(..).collect())
    }),
    ("done", |shared, args| {
        let chain: String = args.next("the chain")?;
        let done = shared.ctx.held::<Value>(chain.clone()).done();
        let mut state = shared.state();
        if done && state.seen.insert(format!("done {chain}")) {
            state.news = true;
        }
        Ok(done.into())
    }),
    ("failing", |shared, args| {
        let (kind, message) = (args.next("the kind")?, args.next("the message")?);
        shared.raised().made(kind, message);
        Ok(Value::Null)
    }),
    ("hold", |shared, args| {
        shared.state().held.insert(args.next("the condition")?);
        Ok(Value::Null)
    }),
    ("log", |shared, args| {
        let (level, line): (String, String) = (args.next("the level")?, args.next("the line")?);
        let log = &shared.ctx.log;
        match level.as_str() {
            "trace" => log.trace(line),
            "debug" => log.debug(line),
            "info" => log.info(line),
            "warn" => log.warn(line),
            "error" => log.error(line),
            _ => return Err(invalid(format!("no level {level:?}"))),
        }
        Ok(Value::Null)
    }),
    ("patched", |shared, args| {
        let id: String = args.next("the id")?;
        let patched = shared.ctx.patched(&id)?;
        let mut state = shared.state();
        if patched && state.seen.insert(format!("patched {id}")) {
            state.news = true;
        }
        Ok(patched.into())
    }),
    ("publish", |shared, args| {
        let key: String = args.next("the key")?;
        shared.ctx.publish(&key, args.value())?;
        shared.state().news = true;
        Ok(Value::Null)
    }),
];

type Own = fn(&Shared, &mut Args) -> Result<Value>;

fn of_the_kit(script: &Loaded) -> World {
    let kit = script.functions.iter();
    kit.fold(World::default(), |world, (name, f)| {
        let f = f.clone();
        world.function(&format!("fn:{name}"), move |args| {
            f(args).map_err(|e| guestbox::Failure::new("Error", e))
        })
    })
}

/// The functions of a script that is loaded and not run, whose verbs nothing calls.
pub(in crate::script) fn without_a_run(script: &Loaded) -> World {
    let own = OWN.iter().map(|(name, _)| *name).chain(["handle"]);
    own.fold(of_the_kit(script), |world, name| {
        world.function(name, |_| Ok(Value::Null))
    })
}

/// The functions of a script in the run of `shared`.
pub(in crate::script) fn of_a_run(script: &Loaded, shared: &Arc<Shared>) -> World {
    let world = OWN.iter().fold(of_the_kit(script), |world, &(name, f)| {
        let shared = shared.clone();
        world.function(name, move |given| {
            let mut args = Args::new(name.to_owned(), given);
            f(&shared, &mut args).map_err(|e| {
                let said = e.to_string();
                let given = shared.raised().give(e);
                given.unwrap_or_else(|_| guestbox::Failure::new("Error", said))
            })
        })
    });
    let held = shared.clone();
    // Gives the number of this binding, which each of its messages carries.
    world.function("handle", move |names| {
        let binding = {
            let mut state = held.state();
            state.bindings += 1;
            state.bindings
        };
        let mut handlers = Handlers::new();
        for name in names.iter().filter_map(Value::as_str) {
            let (to, name) = (held.clone(), name.to_owned());
            handlers = handlers.on(&name.clone(), move |value: Value| {
                let mut state = to.state();
                let message = json!({ "binding": binding, "name": name, "value": value });
                state.messages.push_back(message);
            });
        }
        let bound = held.ctx.handle_all(handlers);
        bound
            .map(|()| binding.into())
            .map_err(|e| guestbox::Failure::new("InvalidArgument", e.to_string()))
    })
}
