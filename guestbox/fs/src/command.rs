//! Command parsing is shared by the native host and the browser.
use crate::Files;
#[cfg(not(target_arch = "wasm32"))]
use guestbox::{End, Failure, Guest, Limits, Script, World};
use serde_json::{Value, json};

impl Files {
    pub(crate) fn command(
        &self,
        name: &str,
        args: Vec<Value>,
    ) -> Result<(String, Value), &'static str> {
        // § bxfh6cg5v@c2kz9
        if name == "python3" {
            return Ok((include_str!("python.py").to_owned(), Value::Array(args)));
        }
        let [arguments, stdin, dir] = args.as_slice() else {
            return Err("invalid command");
        };
        let dir = dir.as_str().ok_or("expected a directory")?;
        let cwd = dir.strip_prefix("/workspace/").unwrap_or("");
        let argv = arguments.as_array().ok_or("expected arguments")?;
        let first = argv.first().and_then(Value::as_str).unwrap_or("-");
        let (code, rest, stdin) = match first {
            "-e" | "-c" => (
                argv.get(1)
                    .and_then(Value::as_str)
                    .ok_or("missing code")?
                    .to_owned(),
                &argv[2..],
                stdin.clone(),
            ),
            "-" => (
                if stdin.is_null() {
                    String::new()
                } else {
                    stdin.as_str().ok_or("expected text source")?.to_owned()
                },
                argv.get(1..).unwrap_or_default(),
                Value::Null,
            ),
            filename => {
                let mut parts: Vec<_> = cwd.split('/').filter(|p| !p.is_empty()).collect();
                let relative = if filename.starts_with('/') {
                    parts.clear();
                    filename
                        .strip_prefix("/workspace/")
                        .ok_or("outside workspace")?
                } else {
                    filename
                };
                for part in relative.split('/') {
                    match part {
                        "" | "." => {}
                        ".." => {
                            parts.pop().ok_or("outside workspace")?;
                        }
                        _ => parts.push(part),
                    }
                }
                let data = self.request(&["read".into(), parts.join("/").into()])?;
                (
                    data.as_str().ok_or("expected text source")?.to_owned(),
                    &argv[1..],
                    stdin.clone(),
                )
            }
        };
        let source = match name {
            "js" => format!(
                "export default async function(host, {{argv, stdin, cwd}}) {{\nconst fs = host.fs, print = (...args) => console.log(...args);\n{code}\n}}"
            ),
            "luau" => format!(
                "return function(host, input)\nlocal arg, stdin, cwd = input.argv, input.stdin, input.cwd\nlocal function fs(...) return host:fs(...) end\n{code}\nend"
            ),
            _ => return Err("unknown interpreter"),
        };
        Ok((source, json!({"argv":rest,"stdin":stdin,"cwd":cwd})))
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Files {
    /// Mount this working copy and add a fresh CPython instance per command.
    pub fn python3(&self, world: World, guest: Guest, limits: Limits) -> World {
        self.interpreter(world, "python3", guest, limits)
    }
    /// Add the js command backed by QuickJS.
    pub fn js(&self, world: World, guest: Guest, limits: Limits) -> World {
        self.interpreter(world, "js", guest, limits)
    }
    /// Add the luau command.
    pub fn luau(&self, world: World, guest: Guest, limits: Limits) -> World {
        self.interpreter(world, "luau", guest, limits)
    }
    fn interpreter(&self, world: World, name: &'static str, guest: Guest, limits: Limits) -> World {
        // § bxfh6cg5v@abpqh
        let files = self.clone();
        let capability = format!("guestbox.{name}");
        self.shell(world).function(&capability, move |args| {
            let (source, input) = files
                .command(name, args)
                .map_err(|msg| Failure::new("Command", msg))?;
            let script = Script {
                name: match name {
                    "js" => "shell.js",
                    "luau" => "shell.luau",
                    _ => "python3.py",
                },
                source: &source,
                input: &input,
                calls: &[],
                modules: Default::default(),
            };
            let (_, turn) = guest
                .start(&script, limits, files.attach(World::default()))
                .map_err(|_| Failure::new("Command", format!("could not start {name}")))?;
            let mut stdout = String::new();
            for line in turn.printed {
                stdout.push_str(&line);
                stdout.push('\n');
            }
            match turn.end {
                Some(End::Done(value)) if name == "python3" => Ok(value),
                Some(End::Done(_)) => Ok(json!({"status": 0, "stdout": stdout})),
                Some(End::Failed { error, .. }) => {
                    let stderr = format!("{}: {}\n", error.kind, error.message);
                    Ok(json!({"status": 1, "stdout": stdout, "stderr": stderr}))
                }
                _ => Err(Failure::new("Command", format!("{name} stopped"))),
            }
        })
    }
}
