//! A guest: the engine of a language, compiled to WebAssembly and loaded.

use std::path::Path;
use std::sync::Arc;

use wasmtime::{InstancePre, Module};

use crate::engine::{TICK, engine};
use crate::held::Held;
use crate::image::Image;
use crate::running::Running;
use crate::turn::{End, Script, Turn};
use crate::world::{Limits, World};
use crate::{Error, wasi};

/// The engine of a language, ready to run any number of scripts at once. Cheap to clone.
#[derive(Clone)]
pub struct Guest(pub(crate) Arc<Loaded>);

pub(crate) struct Loaded {
    pub(crate) linked: InstancePre<Held>,
    /// The bytes an instance holds before its script.
    pub(crate) least: usize,
    /// What the embedder's prelude made of its memory.
    pub(crate) embedded: Option<Image>,
}

pub(crate) fn refused(e: wasmtime::Error) -> Error {
    Error::Guest(format!("{e:#}"))
}

impl Guest {
    /// Compiles a prepared guest for this machine and loads it.
    #[cfg(feature = "compile")]
    pub fn compile(wasm: &[u8]) -> Result<Self, Error> {
        Self::link(&Module::from_binary(engine()?, wasm).map_err(refused)?)
    }

    /// Compiles a prepared guest for this machine, for [`Guest::open`] to load later.
    #[cfg(feature = "compile")]
    pub fn precompile(wasm: &[u8]) -> Result<Vec<u8>, Error> {
        engine()?.precompile_module(wasm).map_err(refused)
    }

    // § one vn4ytbqm6@6b1nn
    /// As [`Guest::precompile`], for another machine: `target` is its triple, such as
    /// `x86_64-unknown-linux-gnu`, and `processor` the least one to run it, `x86-64-v2` to `v4`, or
    /// `None` for any of its architecture. [`Guest::open`] refuses the file on a lesser one. Another
    /// architecture than this machine's needs the feature `cross`.
    #[cfg(feature = "compile")]
    pub fn precompile_for(
        wasm: &[u8],
        target: &str,
        processor: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        let other = crate::engine::other(target, processor)?;
        other.precompile_module(wasm).map_err(refused)
    }

    /// Loads what [`Guest::precompile`] wrote, mapped from its file: every script then shares the
    /// pages it does not write to.
    ///
    /// # Safety
    ///
    /// The file is native code that runs outside any bound: it is one this program, or its build,
    /// made with `precompile`, and nothing else writes to it while a guest lives.
    pub unsafe fn open(path: &Path) -> Result<Self, Error> {
        // SAFETY: the caller's.
        let module = unsafe { Module::deserialize_file(engine()?, path) };
        Self::link(&module.map_err(refused)?)
    }

    /// As [`Guest::open`], from memory, such as the bytes a program includes: each guest keeps a
    /// copy of its own, where a file is shared.
    ///
    /// # Safety
    ///
    /// The bytes are those that [`Guest::precompile`] or [`Guest::precompile_for`] gave.
    pub unsafe fn load(code: &[u8]) -> Result<Self, Error> {
        // SAFETY: the caller's.
        let module = unsafe { Module::deserialize(engine()?, code) };
        Self::link(&module.map_err(refused)?)
    }

    fn link(module: &Module) -> Result<Self, Error> {
        // § one a7c11rtj9@k7f82
        let linker = wasi::linker(module).map_err(refused)?;
        let linked = linker.instantiate_pre(module).map_err(refused)?;
        let memory = module.get_export("memory");
        let memory = memory.and_then(|ty| ty.memory().cloned());
        let memory = memory.ok_or_else(|| Error::Guest("it exports no memory".into()))?;
        let least = memory.minimum().checked_mul(memory.page_size());
        let least = least.and_then(|least| usize::try_from(least).ok());
        let least = least.ok_or_else(|| Error::Guest("its memory is larger than any".into()))?;
        Ok(Self(Arc::new(Loaded {
            linked,
            least,
            embedded: None,
        })))
    }

    /// This guest with a prelude of the embedder's, in the language of its scripts, which gives each
    /// of them another object than `host`. It is loaded here, once: every script starts from what it
    /// left. A guest that has one gets this one in its place.
    pub fn with_prelude(&self, source: &str) -> Result<Self, Error> {
        let image = Running::embed(&self.0, source)?;
        Ok(Self(Arc::new(Loaded {
            linked: self.0.linked.clone(),
            least: image.len(),
            embedded: Some(image),
        })))
    }

    /// The least memory a script of this guest needs, in bytes.
    pub fn least_memory(&self) -> usize {
        self.0.least
    }

    /// Starts `script` and gives its first turn.
    pub fn start(
        &self,
        script: &Script<'_>,
        limits: Limits,
        world: World,
    ) -> Result<(Running, Turn), Error> {
        self.begin(script, limits, world, false)
    }

    // § one cyfygr4fc@d2har
    /// Says whether `script` would start: its modules compile, it loads, and it gives its entry, which
    /// is not called. Its end is `Done` with `null`, or what is wrong with it.
    pub fn check(&self, script: &Script<'_>, limits: Limits, world: World) -> Result<End, Error> {
        let (_, turn) = self.begin(script, limits, world, true)?;
        turn.end
            .ok_or_else(|| Error::Guest("a script that is checked waits".into()))
    }

    fn begin(
        &self,
        script: &Script<'_>,
        limits: Limits,
        world: World,
        check: bool,
    ) -> Result<(Running, Turn), Error> {
        self.holds(limits)?;
        Running::start(&self.0, script, limits, world, check)
    }

    /// Whether `limits` leave room for anything.
    pub(crate) fn holds(&self, limits: Limits) -> Result<(), Error> {
        // § pd9bc33r0@zagbj
        if limits.memory < self.0.least {
            return Err(Error::Limits(format!(
                "this guest holds {} bytes before any script, and the limit is {}",
                self.0.least, limits.memory
            )));
        }
        if limits.compute < TICK {
            return Err(Error::Limits(format!(
                "a script computes {TICK:?} at least between two answers, and the limit is {:?}",
                limits.compute
            )));
        }
        Ok(())
    }
}

impl std::fmt::Debug for Guest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Guest")
            .field("least", &self.0.least)
            .finish()
    }
}
