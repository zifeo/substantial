//! The types of a script, checked before it runs by an engine of their own.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::Error;
use crate::cell::Cell;
use crate::guest::{Guest, refused};
use crate::world::{Limits, World};

/// A script to check the types of, with what its program gives it.
#[derive(Clone, Debug, Serialize)]
pub struct Typed<'a> {
    /// What its mistakes name it.
    pub name: &'a str,
    pub source: &'a str,
    /// The modules it may import, by name, from their sources. Those it imports are checked too.
    pub modules: BTreeMap<&'a str, &'a str>,
    /// What the program gives it, in the language's own form for it: a `.d.luau` of Luau.
    pub definitions: &'a str,
    /// The type of the script's value as its program uses it, such as
    /// `(host: Host, input: any) -> ...any`: a script that names no types is checked by it. Without one,
    /// what such a script does with its parameters is not checked. The function is one that the script
    /// writes and returns, by its name or not: of another, such as what a call gives, its author names the type.
    pub entry: Option<&'a str>,
}

/// A mistake in the types of a script or of a module it imports.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct Mistake {
    pub module: String,
    /// From 1, as the column, which counts bytes.
    pub line: u32,
    pub column: u32,
    pub message: String,
}

impl std::fmt::Display for Mistake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            module,
            line,
            column,
            message,
        } = self;
        write!(f, "{module}:{line}:{column}: {message}")
    }
}

/// The type checker of a language, an engine beside the one that runs its scripts. Cheap to clone.
#[derive(Clone)]
pub struct Checker(Guest);

impl Checker {
    /// Compiles a checker for this machine and loads it. [`Guest::precompile_for`] compiles one for later.
    #[cfg(feature = "compile")]
    pub fn compile(wasm: &[u8]) -> Result<Self, Error> {
        Guest::compile(wasm).map(Self)
    }

    /// As [`Guest::open`].
    ///
    /// # Safety
    ///
    /// As [`Guest::open`].
    pub unsafe fn open(path: &Path) -> Result<Self, Error> {
        // SAFETY: the caller's.
        unsafe { Guest::open(path) }.map(Self)
    }

    /// As [`Guest::load`].
    ///
    /// # Safety
    ///
    /// As [`Guest::load`].
    pub unsafe fn load(code: &[u8]) -> Result<Self, Error> {
        // SAFETY: the caller's.
        unsafe { Guest::load(code) }.map(Self)
    }

    /// The least memory a check needs, in bytes.
    pub fn least_memory(&self) -> usize {
        self.0.least_memory()
    }

    // § one akh9wxdm1@zdtvx
    /// Every mistake in the types of `script`, none where it is right. A check that passes one of `limits`
    /// is [`Error::Stopped`], and definitions or an entry that do not load are [`Error::Definitions`].
    pub fn check(&self, script: &Typed<'_>, limits: Limits) -> Result<Vec<Mistake>, Error> {
        #[derive(Deserialize)]
        struct Told {
            #[serde(default)]
            mistakes: Vec<Mistake>,
            #[serde(default)]
            definitions: Vec<Mistake>,
        }
        self.0.holds(limits)?;
        let text = serde_json::to_vec(script).map_err(|e| Error::Guest(e.to_string()))?;
        let mut cell = Cell::open(&self.0.0, limits, World::default()).map_err(refused)?;
        let types = cell.function("guest_types").map_err(refused)?;
        let told = cell.ask(&types, &text, Duration::ZERO, |text| {
            serde_json::from_slice::<Told>(text)
                .map_err(|e| wasmtime::format_err!("the checker tells no mistakes: {e}"))
        });
        // § one akh9wxdm1.a@gjpp6
        let told = told.map_err(|e| Error::Stopped(cell.bound(&e)))?;
        // § one akh9wxdm1.b@xng4b
        match told.definitions.first() {
            None => Ok(told.mistakes),
            Some(first) => Err(Error::Definitions(first.to_string())),
        }
    }
}
