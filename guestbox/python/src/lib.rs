//! Python owns the provider and the choice of tools. The Rust host owns execution.
use std::collections::BTreeMap;
use std::time::Duration;

use guestbox::{Bound as Limit, End, Failure, Guest, Limits, Running, Script, Turn, World};
use guestbox_fs::{Files, FsLimits};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};

fn invalid(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(e.to_string())
}

#[pyclass(frozen)]
struct Workspace(Files);

#[pymethods]
impl Workspace {
    #[new]
    fn new(
        manifest: Vec<(String, u64)>,
        read: Py<PyAny>,
        max_file: u32,
        max_total: u32,
        read_only: bool,
    ) -> PyResult<Self> {
        let limits = FsLimits::new()
            .max_file_size(max_file.into())
            .max_total_bytes(max_total.into());
        let files = Files::new(
            manifest,
            move |name| {
                Python::attach(|py| {
                    let data = read.call1(py, (name,))?;
                    let bytes = data.bind(py).cast::<pyo3::types::PyBytes>()?.as_bytes();
                    if bytes.len() > max_file as usize {
                        return Err(invalid("file too large"));
                    }
                    Ok(bytes.to_vec())
                })
                .map_err(|_: PyErr| std::io::Error::other("file unavailable"))
            },
            limits,
        )
        .map_err(invalid)?;
        Ok(Self(if read_only { files.read_only() } else { files }))
    }
    fn request(&self, text: &str) -> PyResult<String> {
        let args: Vec<Value> = serde_json::from_str(text).map_err(invalid)?;
        Ok(self.0.request(&args).map_err(invalid)?.to_string())
    }
}

fn output(t: Turn) -> String {
    let calls: Vec<_> = t
        .calls
        .into_iter()
        .map(|c| {
            json!({
                "id": c.id, "name": c.name, "args": c.args, "line": c.line,
            })
        })
        .collect();
    let end = match t.end {
        None => Value::Null,
        Some(End::Done(value)) => json!({"Done": value}),
        Some(End::Failed { call, error }) => json!({"Failed":{"call":call,"error":{
            "kind":error.kind,"message":error.message,"line":error.line,
        }}}),
        Some(End::Stopped { bound, line }) => {
            let reason = match bound {
                Limit::Compute => "Compute",
                Limit::Memory => "Memory",
                Limit::Text => "Text",
                Limit::Stack => "Stack",
                Limit::Engine(_) => "Engine",
            };
            json!({"Stopped":{"bound":reason,"line":line}})
        }
    };
    json!({"calls":calls,"printed":t.printed,"dropped":t.dropped,"end":end}).to_string()
}

#[derive(Deserialize)]
struct Start {
    name: String,
    source: String,
    input: Value,
    calls: Vec<String>,
    variables: BTreeMap<String, String>,
    modules: BTreeMap<String, String>,
    shell: bool,
}

#[pyclass(frozen)]
struct Engine(Guest, Limits);

#[pymethods]
impl Engine {
    #[new]
    fn new(
        py: Python<'_>,
        wasm: &[u8],
        memory: usize,
        compute_ms: u64,
        text: usize,
    ) -> PyResult<Self> {
        let guest = py.detach(|| Guest::compile(wasm)).map_err(invalid)?;
        Ok(Self(
            guest,
            Limits {
                memory,
                compute: Duration::from_millis(compute_ms),
                text,
            },
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Each optional shell engine has a named Python argument"
    )]
    fn start(
        &self,
        py: Python<'_>,
        text: &str,
        functions: BTreeMap<String, Py<PyAny>>,
        files: Option<&Workspace>,
        python: Option<&Engine>,
        javascript: Option<&Engine>,
        luau: Option<&Engine>,
    ) -> PyResult<(Session, String)> {
        let request: Start = serde_json::from_str(text).map_err(invalid)?;
        let mut world = World::default();
        for (key, value) in request.variables {
            world = world.variable(&key, &value);
        }
        for (name, f) in functions {
            world = world.function(&name, move |args| {
                let encoded = Value::Array(args).to_string();
                let answer: String = Python::attach(|py| f.call1(py, (encoded,))?.extract(py))
                    .map_err(|_| Failure::new("FunctionError", "host function failed"))?;
                serde_json::from_str(&answer)
                    .map_err(|_| Failure::new("FunctionError", "invalid host result"))
            });
        }
        if let Some(files) = files {
            // § bxfh6cg5v@4b2ga
            world = if request.shell {
                files.0.shell(world)
            } else {
                files.0.attach(world)
            };
            if let Some(engine) = python {
                world = files.0.python3(world, engine.0.clone(), engine.1);
            }
            if let Some(engine) = javascript {
                world = files.0.js(world, engine.0.clone(), engine.1);
            }
            if let Some(engine) = luau {
                world = files.0.luau(world, engine.0.clone(), engine.1);
            }
        }
        let calls: Vec<_> = request.calls.iter().map(String::as_str).collect();
        let script = Script {
            name: &request.name,
            source: &request.source,
            input: &request.input,
            calls: &calls,
            modules: request
                .modules
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect(),
        };
        let (session, turn) = py
            .detach(|| self.0.start(&script, self.1, world))
            .map_err(invalid)?;
        Ok((Session(session), output(turn)))
    }
}

#[pyclass]
struct Session(Running);

#[pymethods]
impl Session {
    fn answer(&mut self, py: Python<'_>, id: u32, text: &str) -> PyResult<String> {
        let answer = serde_json::from_str(text).map_err(invalid)?;
        Ok(output(py.detach(|| self.0.answer(id, answer))))
    }
    fn again(&mut self, py: Python<'_>, text: &str) -> PyResult<String> {
        let input = serde_json::from_str(text).map_err(invalid)?;
        py.detach(|| self.0.again(&input))
            .map(output)
            .ok_or_else(|| PyRuntimeError::new_err("the script has not ended successfully"))
    }
    fn memory(&self) -> usize {
        self.0.memory()
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Engine>()?;
    m.add_class::<Session>()?;
    m.add_class::<Workspace>()
}
