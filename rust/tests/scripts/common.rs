//! What the tests of a language share: a kit, and a run of a script in a test environment.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::{Value, json};
use substantial::javascript::JavaScript;
use substantial::script::{Kit, Language, Limits};
use substantial::testing::Env;
use substantial::{Context, Error, Preset, Workflow};

/// What the steps of a test did, in order.
pub type Did = Arc<Mutex<Vec<String>>>;

pub fn kit<L: Language>(did: &Did) -> Kit<L> {
    let limits = Limits {
        memory: 48 << 20,
        code_time: Duration::from_millis(500),
    };
    let (book, unbook) = (did.clone(), did.clone());
    Kit::new(limits)
        .step(
            "double",
            |n: u64| async move { Ok::<_, anyhow::Error>(n * 2) },
        )
        .step("refuse", |why: String| async move {
            Err::<Value, _>(anyhow::anyhow!("{why}"))
        })
        .step("book", move |what: String| {
            book.lock().unwrap().push(format!("book {what}"));
            async move { Ok::<_, anyhow::Error>(json!({ "booked": what })) }
        })
        .undo("book", move |booked: Value, what: String| {
            let undone = format!("undo {} {what}", booked["booked"].as_str().unwrap());
            unbook.lock().unwrap().push(undone);
            async move { Ok::<_, anyhow::Error>(()) }
        })
        .function("upper", |text: String| {
            Ok::<_, anyhow::Error>(text.to_uppercase())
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
pub fn javascript(kit: &Kit<JavaScript>, body: &str) -> Workflow<Value> {
    let source = format!(
        "import {{ three }} from 'shared';\nexport default async (c, input) => {{\n{body}\n}}"
    );
    kit.clone()
        .module("shared", "export const three = 3")
        .script("flow.js", &source)
        .unwrap()
        .workflow("flow")
}
