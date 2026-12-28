//! A step that runs a shell script, with sed, awk, jq and the rest, inside the sandbox.

use std::collections::BTreeMap;

use guestbox::{End, Guest, Limits, Script, World};
use serde::Deserialize;
use serde_json::Value;

use crate::{Boxed, Kit, StepOptions};

/// What a script gives the step beside the shell script.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Given {
    /// What the shell script reads.
    stdin: String,
    /// Its files, by their path.
    files: BTreeMap<String, String>,
}

fn run(guest: &Guest, limits: Limits, args: Vec<Value>) -> Result<Value, Boxed> {
    let mut args = args.into_iter();
    let source: String = serde_json::from_value(args.next().unwrap_or_default())?;
    let given: Option<Given> = serde_json::from_value(args.next().unwrap_or_default())?;
    let given = given.unwrap_or_default();
    let input = Value::String(given.stdin);
    let script = Script {
        name: "script.sh",
        source: &source,
        input: &input,
        calls: &[],
        modules: (given.files.iter())
            .map(|(path, text)| (path.as_str(), text.as_str()))
            .collect(),
    };
    // A step runs once: its time and its chance are the machine's.
    let world = World::default().time(std::time::SystemTime::now());
    let (_, turn) = guest.start(&script, limits, world)?;
    match turn.end {
        Some(End::Done(ended)) => Ok(ended),
        Some(End::Failed { error, .. }) => Err(error.message.into()),
        Some(End::Stopped(bound)) => {
            Err(format!("the shell script passed a bound: {bound:?}").into())
        }
        None => Err("the shell script waits for a command that nobody answers".into()),
    }
}

impl Kit {
    /// Adds the step `name`, which runs a shell script in `guest`, the sandbox's `shell`: a script
    /// calls it with the text of the script, then `{ stdin, files }` where it has some, and gets
    /// `{ stdout, stderr, status }`. It reaches no file, network or process of the machine.
    #[must_use]
    pub fn shell(self, name: &str, guest: Guest, limits: Limits, options: StepOptions) -> Self {
        self.step(name, options, move |args| {
            let guest = guest.clone();
            async move {
                let ran = tokio::task::spawn_blocking(move || run(&guest, limits, args)).await;
                ran.map_err(Boxed::from)?
            }
        })
    }
}
