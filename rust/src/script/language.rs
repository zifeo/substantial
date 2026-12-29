//! What differs from one language of scripts to another: its engine, its names and its types.

use std::sync::OnceLock;

use guestbox::Guest;

use crate::error::{Error, Result};

/// A language of scripts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tongue {
    #[cfg(feature = "javascript-runner")]
    JavaScript,
    #[cfg(feature = "luau-runner")]
    Luau,
    #[cfg(feature = "python-runner")]
    Python,
}

pub(super) mod sealed {
    /// The language of a type that only names it.
    pub trait Spoken {
        const TONGUE: super::Tongue;
    }
}

/// A language that a [`Kit`](super::Kit) is made for.
#[allow(private_bounds)]
pub trait Language: sealed::Spoken + Send + Sync + 'static {}
impl<L: sealed::Spoken + Send + Sync + 'static> Language for L {}

/// The engine of a language as the build script compiled it, for this process, with its prelude.
macro_rules! engine {
    ($file:literal, $prelude:literal) => {{
        static ENGINE: OnceLock<std::result::Result<Guest, String>> = OnceLock::new();
        ENGINE.get_or_init(|| {
            let compiled = include_bytes!(concat!(env!("OUT_DIR"), "/", $file));
            // SAFETY: the bytes come from this build's script, which `Guest::precompile_for` gave them.
            let engine = unsafe { Guest::load(compiled) };
            let engine = engine.and_then(|engine| engine.with_prelude(include_str!($prelude)));
            engine.map_err(|e| e.to_string())
        })
    }};
}

impl Tongue {
    // § one h5zz26e34@0fd1h
    /// Its engine, with the verbs of Substantial, loaded once for the process.
    pub(super) fn engine(self) -> Result<&'static Guest> {
        let engine = match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => engine!("javascript.cwasm", "preludes/javascript.js"),
            #[cfg(feature = "luau-runner")]
            Self::Luau => engine!("luau.cwasm", "preludes/luau.luau"),
            #[cfg(feature = "python-runner")]
            Self::Python => engine!("python.cwasm", "preludes/python.py"),
        };
        engine.as_ref().map_err(|e| Error::Module(e.clone()))
    }

    // § one gz3hneh6j.a@g60fw
    /// The kind of a bug of a script, which its engine calls `kind`. Luau has no classes of errors.
    pub(super) fn bug(self, kind: String) -> String {
        #[cfg(feature = "luau-runner")]
        if self == Self::Luau && !["InvalidArgument", "Json", "NotCompressible"].contains(&&*kind) {
            return "LuauError".to_owned();
        }
        kind
    }

    // § one gz3hneh6j@n9azz
    /// The names of a context, which no step may take.
    pub(super) fn verbs(self) -> &'static [&'static str] {
        match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => &[
                "cancel",
                "chain",
                "child",
                "continueAsNew",
                "continueAsNewTo",
                "cost",
                "handle",
                "iterate",
                "log",
                "now",
                "patched",
                "poll",
                "publish",
                "random",
                "receive",
                "result",
                "rollback",
                "saga",
                "schedule",
                "send",
                "sleep",
                "sleepUntil",
                "start",
                "uuid",
                "waitUntil",
            ],
            #[cfg(feature = "luau-runner")]
            Self::Luau => &[
                "all",
                "cancel",
                "chain",
                "child",
                "continue_as_new",
                "continue_as_new_to",
                "cost",
                "handle",
                "handle_all",
                "iterate",
                "log",
                "now",
                "patched",
                "poll",
                "publish",
                "race",
                "random",
                "receive",
                "result",
                "rollback",
                "saga",
                "schedule",
                "send",
                "sleep",
                "sleep_until",
                "start",
                "uuid",
                "wait_until",
            ],
            #[cfg(feature = "python-runner")]
            Self::Python => &[
                "cancel",
                "chain",
                "child",
                "continue_as_new",
                "cost",
                "handle",
                "iterate",
                "log",
                "now",
                "patched",
                "poll",
                "publish",
                "random",
                "receive",
                "result",
                "rollback",
                "saga",
                "schedule",
                "send",
                "sleep",
                "sleep_until",
                "start",
                "uuid",
                "wait_until",
            ],
        }
    }

    /// The words of the language that name nothing.
    fn keywords(self) -> &'static str {
        match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => {
                "arguments await break case catch class const continue debugger default delete do else \
                 enum eval export extends false finally for function if implements import in \
                 instanceof interface let new null package private protected public return static \
                 super switch this throw true try typeof undefined var void while with yield"
            }
            #[cfg(feature = "luau-runner")]
            Self::Luau => {
                "and break do else elseif end false for function if in local nil not or repeat return \
                 then true until while"
            }
            #[cfg(feature = "python-runner")]
            Self::Python => {
                "False None True and as assert async await break class continue def del elif else \
                 except finally for from global if import in is lambda nonlocal not or pass raise \
                 return try while with yield"
            }
        }
    }

    /// Whether an embedder may give a script a global function `name`. JavaScript and Python have too
    /// many of their own to list: their preludes refuse a name that is taken.
    pub(super) fn is_function(self, name: &str) -> bool {
        #[cfg(feature = "luau-runner")]
        if self == Self::Luau && GLOBALS.contains(&name) {
            return false;
        }
        self.is_name(name)
    }

    /// Whether a script writes `name` as a name of its own.
    fn is_name(self, name: &str) -> bool {
        name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && (name.bytes()).all(|c| c.is_ascii_alphanumeric() || c == b'_')
            && !self.keywords().split_whitespace().any(|word| word == name)
    }

    /// Whether a script may call a step as a method `name` of its context.
    pub(super) fn is_method(self, name: &str) -> bool {
        // The context of Python has fields of its own, whose names start with it.
        #[cfg(feature = "python-runner")]
        if self == Self::Python && name.starts_with('_') {
            return false;
        }
        self.is_name(name) && !self.verbs().contains(&name)
    }

    /// How a script calls the step `name`.
    pub(super) fn call(self, name: &str) -> String {
        match self {
            #[cfg(feature = "luau-runner")]
            Self::Luau => format!("c:{name}"),
            #[cfg(any(feature = "javascript-runner", feature = "python-runner"))]
            _ => format!("c.{name}"),
        }
    }

    /// What a script finds beside its kit, as definitions that an editor reads.
    fn definitions(self) -> &'static str {
        match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => include_str!("types/javascript.d.ts"),
            #[cfg(feature = "luau-runner")]
            Self::Luau => include_str!("types/luau.d.luau"),
            #[cfg(feature = "python-runner")]
            Self::Python => include_str!("types/python.pyi"),
        }
    }

    /// The definition of a step, its signature read by [`Tongue::reads`].
    fn step(self, name: &str, signature: &str) -> String {
        match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => {
                let (generic, given, value) = parts(signature).unwrap_or(ANY_OF_JAVASCRIPT);
                format!("  {name}{generic}({given}): Promise<{value}>;\n")
            }
            #[cfg(feature = "luau-runner")]
            Self::Luau => {
                let of_any = parts(signature).unwrap_or(("", "...any", "any"));
                let (generic, given, value) = of_any;
                format!(
                    "  {name}: {generic}({}) -> {value},\n",
                    after("self: Context", given)
                )
            }
            #[cfg(feature = "python-runner")]
            Self::Python => {
                let (_, given, value) = parts(signature).unwrap_or(ANY_OF_PYTHON);
                format!(
                    "    def {name}({}) -> Future[{value}]: ...\n",
                    after("self", given)
                )
            }
        }
    }

    fn function(self, name: &str, signature: &str) -> String {
        match self {
            #[cfg(feature = "javascript-runner")]
            Self::JavaScript => {
                let (generic, given, value) = parts(signature).unwrap_or(ANY_OF_JAVASCRIPT);
                format!("declare function {name}{generic}({given}): {value};\n")
            }
            #[cfg(feature = "luau-runner")]
            Self::Luau => format!(
                "declare {name}: {}\n",
                if signature.is_empty() {
                    "(...any) -> any"
                } else {
                    signature
                }
            ),
            #[cfg(feature = "python-runner")]
            Self::Python => {
                let (_, given, value) = parts(signature).unwrap_or(ANY_OF_PYTHON);
                format!("def {name}({given}) -> {value}: ...\n")
            }
        }
    }

    /// Whether `signature` is that of a function: `(a: A) -> B`, or the same with `=>`.
    pub(super) fn reads(self, signature: &str) -> bool {
        // Luau has types of functions that this does not read, such as a name for one.
        #[cfg(feature = "luau-runner")]
        if self == Self::Luau {
            return true;
        }
        parts(signature).is_some()
    }

    /// The definitions of all a script finds: `steps` and `functions` are names with their signatures,
    /// `own` what the embedder adds.
    pub(super) fn types<'a>(
        self,
        own: &str,
        steps: impl Iterator<Item = (&'a str, &'a str)>,
        functions: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> String {
        // § gymgpvmf8@t78e6
        let steps: String = steps.map(|(name, s)| self.step(name, s)).collect();
        let functions: String = functions.map(|(name, s)| self.function(name, s)).collect();
        // The line that says so, in the comments of its language.
        let known = self.definitions();
        let line = known
            .lines()
            .find(|line| line.trim_end().ends_with(" steps"));
        let line = line.expect("each language keeps a line for its steps");
        let verbs = known.replace(&format!("{line}\n"), &steps);
        match self {
            #[cfg(feature = "luau-runner")]
            Self::Luau => format!("{own}{verbs}{functions}"),
            // The imports of Python come first.
            #[cfg(any(feature = "javascript-runner", feature = "python-runner"))]
            _ => format!("{verbs}\n{own}{functions}"),
        }
        // § end gymgpvmf8
    }
}

/// The globals of a script of Luau, beside the functions of its kit.
#[cfg(feature = "luau-runner")]
const GLOBALS: [&str; 35] = [
    "_VERSION",
    "assert",
    "bit32",
    "buffer",
    "days",
    "error",
    "fail",
    "getmetatable",
    "hours",
    "ipairs",
    "math",
    "minutes",
    "next",
    "null",
    "object",
    "os",
    "pairs",
    "pcall",
    "print",
    "rawequal",
    "rawget",
    "rawlen",
    "rawset",
    "require",
    "select",
    "setmetatable",
    "string",
    "table",
    "tonumber",
    "tostring",
    "type",
    "typeof",
    "utf8",
    "vector",
    "xpcall",
];

#[cfg(feature = "javascript-runner")]
const ANY_OF_JAVASCRIPT: (&str, &str, &str) = ("", "...args: any[]", "any");
#[cfg(feature = "python-runner")]
const ANY_OF_PYTHON: (&str, &str, &str) = ("", "*args: Any", "Any");

/// `first`, then `rest` where there is one.
#[cfg(any(feature = "luau-runner", feature = "python-runner"))]
fn after(first: &str, rest: &str) -> String {
    match rest {
        "" => first.to_owned(),
        rest => format!("{first}, {rest}"),
    }
}

/// The types it is generic over, the parameters and the value of `<T>(a: A) -> B`.
fn parts(signature: &str) -> Option<(&str, &str, &str)> {
    let open = signature.find('(')?;
    let (generic, rest) = signature.split_at(open);
    if !generic.is_empty() && !(generic.starts_with('<') && generic.trim_end().ends_with('>')) {
        return None;
    }
    let mut depth = 0;
    let close = rest.find(|c| {
        depth += match c {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        depth == 0
    })?;
    let value = rest[close + 1..].trim_start();
    let value = value.strip_prefix("->").or(value.strip_prefix("=>"))?;
    Some((generic.trim_end(), rest[1..close].trim(), value.trim()))
}

#[cfg(test)]
mod tests {
    use super::Tongue;

    /// The members of the context in the definitions of a language.
    fn members(definitions: &str, starts: &str) -> Vec<String> {
        let context = definitions.split(starts).nth(1).unwrap();
        let context = context.split(" steps\n").next().unwrap();
        let name = |line: &str| {
            let line = line.trim().trim_start_matches("readonly ");
            let line = line.trim_start_matches("async ").trim_start_matches("def ");
            let end = line.find(|c: char| !c.is_ascii_alphanumeric() && c != '_')?;
            let named = end > 0 && "(<:[".contains(&line[end..=end]);
            named.then(|| line[..end].to_owned())
        };
        let indent = |line: &str| line.len() - line.trim_start().len();
        let own = (context.lines().filter(|line| !line.trim().is_empty()))
            .map(indent)
            .min()
            .unwrap();
        let mut members: Vec<_> = (context.lines())
            .filter(|line| {
                indent(line) == own && line.trim().starts_with(|c: char| c.is_ascii_lowercase())
            })
            .filter_map(name)
            .collect();
        members.sort_unstable();
        members.dedup();
        members
    }

    #[test]
    fn the_definitions_give_the_verbs_and_no_other() {
        let languages = [
            #[cfg(feature = "javascript-runner")]
            (Tongue::JavaScript, "interface Context {\n"),
            #[cfg(feature = "luau-runner")]
            (Tongue::Luau, "export type Context = {\n"),
            #[cfg(feature = "python-runner")]
            (Tongue::Python, "class Context:\n"),
        ];
        for (tongue, starts) in languages {
            assert_eq!(members(tongue.definitions(), starts), tongue.verbs());
        }
    }
}
