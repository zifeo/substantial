//! What the tests of a language share: a kit, and a run of a script in a test environment.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use guestbox::{Guest, Limits};
use guestbox_substantial::{Kit, StepOptions};
use serde_json::{Value, json};
use substantial::testing::Env;
use substantial::{Context, Error, Preset, Retry, Workflow, seconds};

/// The guest of `language` with Substantial's prelude, compiled once.
pub fn named(language: &str) -> Guest {
    static GUESTS: Mutex<BTreeMap<String, Guest>> = Mutex::new(BTreeMap::new());
    let mut guests = GUESTS.lock().unwrap_or_else(|e| e.into_inner());
    let load = || {
        let path = format!("{}/dist/{language}.wasm", env!("CARGO_MANIFEST_DIR"));
        let wasm = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}, run prepare.sh"));
        Guest::compile(&wasm).unwrap()
    };
    guests
        .entry(language.to_owned())
        .or_insert_with(load)
        .clone()
}

/// What the steps of a test did, in order.
pub type Did = Arc<Mutex<Vec<String>>>;

pub fn kit(guest: &Guest, did: &Did) -> Kit {
    let limits = Limits {
        memory: 32 << 20,
        compute: Duration::from_millis(500),
        text: 1 << 20,
    };
    let once = StepOptions {
        retry: Some(Retry {
            max_attempts: 1,
            initial: seconds(1),
            max: seconds(1),
            multiplier: 1.0,
            deadline: None,
        }),
        ..StepOptions::default()
    };
    let (book, unbook) = (did.clone(), did.clone());
    Kit::new(guest.clone(), limits)
        .step("double", StepOptions::default(), |args| async move {
            Ok::<_, anyhow::Error>(json!(args[0].as_u64().unwrap() * 2))
        })
        .step("refuse", once, |args| async move {
            Err::<Value, _>(anyhow::anyhow!("{}", args[0].as_str().unwrap()))
        })
        .step("book", once, move |args| {
            let what = args[0].as_str().unwrap().to_owned();
            book.lock().unwrap().push(format!("book {what}"));
            async move { Ok::<_, anyhow::Error>(json!({ "booked": what })) }
        })
        .undo("book", move |args| {
            let undone = format!(
                "undo {} {}",
                args[0]["booked"].as_str().unwrap(),
                args[1].as_str().unwrap()
            );
            unbook.lock().unwrap().push(undone);
            async move { Ok::<_, anyhow::Error>(Value::Null) }
        })
        .function("upper", |args| {
            Ok(args[0].as_str().unwrap().to_uppercase().into())
        })
}

/// The child of the tests: it ends with the answer it receives.
pub fn asked() -> Workflow<Value> {
    Workflow::new("asked", |c: Context, _: Value| async move {
        c.receive::<Value>("answer").await
    })
}

pub struct Flow {
    pub env: Env,
    pub run: substantial::Run<Value>,
    pub did: Did,
}

/// An environment whose worker serves `workflow`.
pub async fn opened(workflow: &Workflow<Value>) -> Env {
    let at = Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap();
    let env = Env::open(at).await.unwrap();
    let worker = env.worker(vec![workflow.clone(), asked()]);
    worker.preset(Preset::Script).start().unwrap();
    env
}

impl Flow {
    /// Starts `workflow`, and settles.
    pub async fn start(workflow: &Workflow<Value>, input: Value) -> Self {
        let env = opened(workflow).await;
        let run = env.start(workflow, input).id("r").await.unwrap();
        env.settle().await.unwrap();
        Self {
            env,
            run,
            did: Did::default(),
        }
    }

    pub async fn result(self) -> Result<Value, Error> {
        let ended = self.run.result().await;
        self.env.check().await.unwrap();
        self.env.close().await;
        ended
    }

    pub fn did(&self) -> Vec<String> {
        self.did.lock().unwrap().clone()
    }
}

/// The workflow `flow` whose body is `body`, in JavaScript.
pub fn javascript(kit: &Kit, body: &str) -> Workflow<Value> {
    let source = format!(
        "import {{ three }} from 'shared';\nexport default async (c, input) => {{\n{body}\n}}"
    );
    kit.clone()
        .module("shared", "export const three = 3")
        .workflow("flow", "flow.js", &source)
}
