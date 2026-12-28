//! Each verb written twice, in Rust and in Luau: the two record the same history, and each goes on
//! from what the other recorded.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use substantial as s;
use substantial::luau::{Kit, Limits};
use substantial::testing::Env;
use substantial::{Context, Trial, Workflow};

/// What the world does once the run waits.
#[derive(Clone, Copy)]
enum Move {
    Advance(Duration),
    Send(&'static str, &'static str, &'static str),
    Cancel(&'static str),
}

fn kit() -> Kit {
    let limits = Limits {
        memory: 16 << 20,
        code_time: Duration::from_secs(5),
    };
    Kit::new(limits)
        .step(
            "double",
            |n: u64| async move { Ok::<_, anyhow::Error>(n * 2) },
        )
        .step("refuse", |why: String| async move {
            Err::<Value, _>(anyhow::Error::from(s::Permanent::new(anyhow::anyhow!(why))))
        })
}

fn scripted(name: &str, body: &str) -> Workflow<Value> {
    let source = format!("return function(c, input)\n{body}\nend");
    let script = kit().script(&format!("{name}.luau"), &source).unwrap();
    script.workflow(name)
}

/// Ends with the answer it receives.
fn asked() -> Workflow<Value> {
    Workflow::new("asked", |c: Context, _: Value| async move {
        c.receive::<Value>("answer").await
    })
}

/// Every chain of a run of `flow` moved by `moves`: how it stands and its events.
async fn told(flow: &Workflow<Value>, other: &Workflow<Value>, moves: &[Move]) -> Told {
    let env = Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap())
        .await
        .unwrap();
    env.worker(vec![flow.clone(), asked()])
        .preset(s::Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
    let run = env.start(flow, json!({ "n": 21 })).id("r").await.unwrap();
    env.settle().await.unwrap();
    for next in moves {
        same(&run, other).await;
        match *next {
            Move::Advance(d) => env.advance(d).await.unwrap(),
            Move::Send(chain, name, value) => {
                let to = env.run(asked(), chain);
                to.send(name, value).id("m").await.unwrap();
            }
            Move::Cancel(reason) => run.cancel(reason).await.unwrap(),
        }
        env.settle().await.unwrap();
    }
    same(&run, other).await;
    let mut chains = BTreeMap::new();
    for chain in ["r", "r.child", "r.1", "r.2"] {
        let run = env.run(asked(), chain);
        let Ok(status) = run.status().await else {
            continue;
        };
        let events = run.history().await.unwrap();
        // Only a script's steps record their arguments: the host sees those of its own as a closure.
        let event = |mut e: s::HistoryEvent| {
            e.data.as_object_mut().unwrap().remove("args");
            // The error that leaves a script names its line.
            if let Some(Value::String(m)) = e.data.pointer_mut("/error/message")
                && let Some((_, said)) = m
                    .strip_prefix("flow.luau:")
                    .and_then(|m| m.split_once(": "))
            {
                *m = said.to_owned();
            }
            (e.kind, e.data)
        };
        let events = events.into_iter().map(event).collect();
        chains.insert(chain.to_owned(), (format!("{status:?}"), events));
    }
    env.check().await.unwrap();
    env.close().await;
    chains
}

/// What the run recorded is what `other` does, unless the run went on as another workflow.
async fn same(run: &s::Run<Value>, other: &Workflow<Value>) {
    match run.try_with(other.clone()).await {
        Ok(Trial::Same) | Err(s::Error::InvalidArgument(_)) => {}
        trial => panic!("{trial:?}"),
    }
}

type Told = BTreeMap<String, (String, Vec<(String, Value)>)>;

/// The step of the kit, as the host declares it.
#[s::step(name = "double")]
async fn double(n: u64) -> anyhow::Result<u64> {
    Ok(n * 2)
}

#[s::step(name = "refuse")]
async fn refuse(why: String) -> anyhow::Result<Value> {
    Err(s::Permanent::new(anyhow::anyhow!(why)).into())
}

type Code = fn(Context, Value) -> BoxFuture<'static, s::Result<Value>>;

struct Case {
    verb: &'static str,
    rust: Code,
    luau: &'static str,
    moves: &'static [Move],
}

const MINUTE: Duration = Duration::from_secs(60);
const LONGER: Duration = Duration::from_secs(90);

fn cases() -> Vec<Case> {
    vec![
        Case {
            verb: "steps",
            rust: |_, input| {
                Box::pin(async move {
                    let n = double(input["n"].as_u64().unwrap()).await?;
                    Ok(json!(double(n).await?))
                })
            },
            luau: "return c:double(c:double(input.n))",
            moves: &[],
        },
        Case {
            verb: "steps side by side",
            rust: |c, _| {
                Box::pin(async move {
                    let slept = async {
                        c.sleep(MINUTE).await?;
                        double(1).await
                    };
                    let heard = async {
                        let n: String = c.receive("n").await?;
                        double(n.parse().unwrap()).await
                    };
                    let (a, b, c, d) = tokio::try_join!(double(3), double(4), slept, heard)?;
                    Ok(json!([a, b, c, d]))
                })
            },
            luau: "return c:all({
                     function() return c:double(3) end,
                     function() return c:double(4) end,
                     function() c:sleep(60) return c:double(1) end,
                     function() return c:double(tonumber(c:receive('n'))) end,
                   })",
            moves: &[Move::Send("r", "n", "5"), Move::Advance(MINUTE)],
        },
        Case {
            verb: "a failed step",
            rust: |_, _| Box::pin(async move { refuse("no".into()).await }),
            luau: "return c:refuse('no')",
            moves: &[],
        },
        Case {
            verb: "sleep and sleep_until",
            rust: |c, _| {
                Box::pin(async move {
                    c.sleep(MINUTE).await?;
                    let now = c.now().await?;
                    c.sleep_until(now + chrono::Duration::seconds(90)).await?;
                    Ok(json!("awake"))
                })
            },
            luau: "c:sleep(60)\nc:sleep_until(c:now() + 90)\nreturn 'awake'",
            moves: &[Move::Advance(MINUTE), Move::Advance(LONGER)],
        },
        Case {
            verb: "receive",
            rust: |c, _| {
                Box::pin(async move {
                    let late = c.receive::<Value>("none").timeout(MINUTE).await;
                    assert!(matches!(late, Err(s::Error::WaitTimeout { .. })));
                    c.receive::<Value>("word").await
                })
            },
            luau: "local ok = pcall(function() return c:receive('none', { timeout = 60 }) end)
                   assert(not ok)
                   return c:receive('word')",
            moves: &[Move::Advance(MINUTE), Move::Send("r", "word", "hello")],
        },
        Case {
            verb: "publish, patched and fail",
            rust: |c, _| {
                Box::pin(async move {
                    if c.patched("new")? {
                        c.publish("at", json!({ "turn": 1 }))?;
                    }
                    c.sleep(MINUTE).await?;
                    Err(s::Error::fail("Refused", "not today"))
                })
            },
            luau: "if c:patched('new') then c:publish('at', { turn = 1 }) end
                   c:sleep(60)
                   fail('Refused', 'not today')",
            moves: &[Move::Advance(MINUTE)],
        },
        Case {
            verb: "start, send, wait_until, result and cancel of children",
            rust: |c, _| {
                Box::pin(async move {
                    let one = c.start(&asked(), json!({})).id("r.1").await?;
                    let two = (c.start(&asked(), json!({})).id("r.2").abandon()).await?;
                    c.send(one.chain(), "answer", "yes").await?;
                    let (a, b) = (one.clone(), two.clone());
                    c.wait_until(move || a.done() || b.done()).await?;
                    two.cancel("late").await?;
                    let lost = two.result().await;
                    assert!(matches!(lost, Err(s::Error::RunFailed { .. })));
                    let same = c.result::<Value>(one.chain()).await?;
                    Ok(json!([one.result().await?, same]))
                })
            },
            luau: "local one = c:start('asked', object(), { id = 'r.1' })
                   local two = c:start('asked', {}, { id = 'r.2', abandon = true })
                   c:send(one:chain(), 'answer', 'yes')
                   c:wait_until(function() return one:done() or two:done() end)
                   two:cancel('late')
                   assert(not pcall(function() return two:result() end))
                   local same = c:result(one:chain())
                   return { one:result(), same }",
            moves: &[],
        },
        Case {
            verb: "iterate and child",
            rust: |c, _| {
                Box::pin(async move {
                    c.iterate(json!({ "turn": 0 }), |c, mut state| async move {
                        state["turn"] = json!(state["turn"].as_u64().unwrap() + 1);
                        if state["turn"] == 1 {
                            let child = c.start(&asked(), json!({})).id("r.child").await?;
                            state["child"] = json!(child.chain());
                        }
                        c.sleep(MINUTE).await?;
                        if state["turn"] == 3 {
                            let child = c.child::<Value>(state["child"].as_str().unwrap());
                            return Ok(ControlFlow::Break(child.await?.result().await?));
                        }
                        Ok(ControlFlow::Continue(state))
                    })
                    .await
                })
            },
            luau: "for state in c:iterate({ turn = 0 }) do
                     state.turn += 1
                     if state.turn == 1 then
                       state.child = c:start('asked', {}, { id = 'r.child' }):chain()
                     end
                     c:sleep(60)
                     if state.turn == 3 then return c:child(state.child):result() end
                   end",
            moves: &[
                Move::Advance(MINUTE),
                Move::Send("r.child", "answer", "at last"),
                Move::Advance(MINUTE),
                Move::Advance(MINUTE),
            ],
        },
        Case {
            verb: "continue_as_new",
            rust: |c, input| {
                Box::pin(async move {
                    c.sleep(MINUTE).await?;
                    match input["n"].as_u64().unwrap() {
                        21 => Err(c.continue_as_new(json!({ "n": 22 })).await),
                        n => Ok(json!(n)),
                    }
                })
            },
            luau: "c:sleep(60)
                   if input.n == 21 then c:continue_as_new({ n = 22 }) end
                   return input.n",
            moves: &[Move::Advance(MINUTE), Move::Advance(MINUTE)],
        },
        Case {
            verb: "continue_as_new_to",
            rust: |c, _| {
                Box::pin(async move { Err(c.continue_as_new_to(&asked(), json!({})).await) })
            },
            luau: "c:continue_as_new_to('asked', {})",
            moves: &[Move::Send("r", "answer", "done")],
        },
        Case {
            verb: "cancel of itself",
            rust: |c, _| Box::pin(async move { Err(c.cancel("enough").await) }),
            luau: "c:cancel('enough')",
            moves: &[],
        },
        Case {
            verb: "a cancel from outside",
            rust: |c, _| Box::pin(async move { c.receive::<Value>("word").await }),
            luau: "return c:receive('word')",
            moves: &[Move::Cancel("stop")],
        },
        Case {
            verb: "random, uuid, cost and chain",
            rust: |c, _| {
                Box::pin(async move {
                    let (x, id) = (c.random().await?, c.uuid().await?);
                    let paid = c.cost().await?.requests > 0;
                    c.sleep(MINUTE).await?;
                    Ok(json!([x < 1.0, id.len(), paid, c.chain()]))
                })
            },
            luau: "local x, id = c:random(), c:uuid()
                   local paid = c:cost().requests > 0
                   c:sleep(60)
                   return { x < 1, #id, paid, c:chain() }",
            moves: &[Move::Advance(MINUTE)],
        },
    ]
}

#[tokio::test]
async fn a_script_records_what_the_same_workflow_of_the_host_records() {
    for Case {
        verb,
        rust,
        luau,
        moves,
    } in cases()
    {
        let host = Workflow::new("flow", rust);
        let script = scripted("flow", luau);
        let ours = told(&host, &script, moves).await;
        let theirs = told(&script, &host, moves).await;
        let ended = &ours["r"].0;
        assert!(
            ["Completed", "Failed", "Cancelled"].contains(&ended.as_str()),
            "{verb}: {ended}"
        );
        assert_eq!(theirs, ours, "{verb}");
    }
}
