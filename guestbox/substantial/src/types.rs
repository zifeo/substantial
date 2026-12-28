//! What a script finds, as definitions that an editor reads.

use crate::Kit;

/// The language of a script.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Language {
    /// A `.d.ts`, for JavaScript checked by TypeScript.
    JavaScript,
    /// A `__builtins__.pyi`, the name by which a type checker of Python finds what no import gives.
    Python,
    /// A `.d.luau`.
    Luau,
}

/// The parameters and the value of `(a: A) -> B`, or of the same with `=>`.
fn parts(name: &str, signature: &str) -> (String, String) {
    let mut depth = 0;
    let end = signature.find(|c| {
        depth += match c {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        depth == 0
    });
    let found = end.filter(|_| signature.starts_with('(')).and_then(|end| {
        let value = signature[end + 1..].trim_start();
        let value = value.strip_prefix("->").or(value.strip_prefix("=>"))?;
        Some((signature[1..end].trim().to_owned(), value.trim().to_owned()))
    });
    found.unwrap_or_else(|| panic!("the signature of {name:?} is no function's: {signature:?}"))
}

/// `first`, then `rest` where there is one.
fn after(first: &str, rest: &str) -> String {
    match rest {
        "" => first.to_owned(),
        rest => format!("{first}, {rest}"),
    }
}

impl Language {
    fn verbs(self) -> &'static str {
        match self {
            Self::JavaScript => include_str!("../types/javascript.d.ts"),
            Self::Python => include_str!("../types/python.pyi"),
            Self::Luau => include_str!("../types/luau.d.luau"),
        }
    }

    /// The line of the verbs that the steps take the place of.
    fn steps(self) -> &'static str {
        match self {
            Self::JavaScript => "  // steps\n",
            Self::Python => "    # steps\n",
            Self::Luau => "  -- steps\n",
        }
    }

    /// The signature of what the embedder gives none for.
    fn any(self) -> &'static str {
        match self {
            Self::JavaScript => "(...args: any[]) => any",
            Self::Python => "(*args: Any) -> Any",
            Self::Luau => "(...any) -> any",
        }
    }

    fn step(self, name: &str, given: &str, value: &str) -> String {
        match self {
            Self::JavaScript => format!("  {name}({given}): Promise<{value}>;\n"),
            Self::Python => {
                let given = after("self", given);
                format!("    def {name}({given}) -> Future[{value}]: ...\n")
            }
            Self::Luau => {
                let given = after("self: Context", given);
                format!("  {name}: ({given}) -> {value},\n")
            }
        }
    }

    fn function(self, name: &str, given: &str, value: &str) -> String {
        match self {
            Self::JavaScript => format!("declare function {name}({given}): {value};\n"),
            Self::Python => format!("def {name}({given}) -> {value}: ...\n"),
            Self::Luau => format!("declare {name}: ({given}) -> {value}\n"),
        }
    }
}

pub(crate) fn definitions(kit: &Kit, language: Language) -> String {
    for name in kit.signatures.keys() {
        let known = kit.steps.contains_key(name) || kit.functions.contains_key(name);
        assert!(
            known,
            "a signature for {name:?}, which is no step or function"
        );
    }
    let signature = |name: &String| {
        let given = kit.signatures.get(name).map(String::as_str);
        parts(name, given.unwrap_or(language.any()))
    };
    let steps = kit.steps.keys().map(|name| {
        let (given, value) = signature(name);
        language.step(name, &given, &value)
    });
    let functions = kit.functions.keys().map(|name| {
        let (given, value) = signature(name);
        language.function(name, &given, &value)
    });
    let verbs = language
        .verbs()
        .replace(language.steps(), &steps.collect::<String>());
    let functions = functions.collect::<String>();
    match language {
        Language::Luau => format!("{}{verbs}{functions}", kit.types),
        // The imports of Python come first.
        _ => format!("{verbs}\n{}{functions}", kit.types),
    }
}
