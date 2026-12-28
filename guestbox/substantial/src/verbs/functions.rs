//! The functions that answer a script at once.

use std::sync::Arc;

use guestbox::World;
use serde_json::{Value, json};
use substantial::{Handlers, Result};

use super::args::{Args, invalid};
use super::bodies::Next;
use crate::Kit;
use crate::drive::Shared;

/// The kit's functions, and those of the preludes.
pub(crate) fn at_once(kit: &Kit, shared: &Arc<Shared>) -> World {
    let mut world = World::default();
    for (name, f) in &kit.functions {
        let f = f.clone();
        world = world.function(&format!("fn:{name}"), move |args| f(args));
    }
    let add = |world: World, name: &'static str, f: fn(&Shared, &mut Args) -> Result<Value>| {
        let shared = shared.clone();
        world.function(name, move |given| {
            let mut args = Args {
                verb: name.to_owned(),
                given: given.into_iter(),
            };
            f(&shared, &mut args).map_err(|e| {
                let said = e.to_string();
                let mut raised = shared.raised();
                raised
                    .give(e)
                    .unwrap_or_else(|_| guestbox::Failure::new("Error", said))
            })
        })
    };
    world = add(world, "publish", |shared, args| {
        let key: String = args.next("the key")?;
        shared.ctx.publish(&key, args.value())?;
        Ok(Value::Null)
    });
    world = add(world, "patched", |shared, args| {
        Ok(shared.ctx.patched(&args.next::<String>("the id")?)?.into())
    });
    world = add(world, "chain", |shared, _| Ok(shared.ctx.chain().into()));
    world = add(world, "log", |shared, args| {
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
    });
    world = add(world, "hold", |shared, args| {
        shared.state().held.insert(args.next("the condition")?);
        Ok(Value::Null)
    });
    world = add(world, "leave", |shared, args| {
        let key: u64 = args.next("the loop")?;
        if let Some(under_way) = shared.state().loops.get(&key) {
            under_way.answer(Next::Break);
        }
        Ok(Value::Null)
    });
    world = add(world, "failing", |shared, args| {
        let (kind, message) = (args.next("the kind")?, args.next("the message")?);
        shared.raised().made(kind, message);
        Ok(Value::Null)
    });
    world = add(world, "done", |shared, args| {
        let chain: String = args.next("the chain")?;
        let done = shared.child(&chain)?.done();
        let mut state = shared.state();
        if done && state.seen.insert(format!("done {chain}")) {
            state.news = true;
        }
        Ok(done.into())
    });
    // Those that came as the handlers were bound, for a script that goes on only once they ran.
    world = add(world, "delivered", |shared, _| {
        Ok(shared.state().messages.drain(..).collect())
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
                state.news = true;
            });
        }
        let bound = held.ctx.handle_all(handlers);
        bound
            .map(|()| binding.into())
            .map_err(|e| guestbox::Failure::new("InvalidArgument", e.to_string()))
    })
}
