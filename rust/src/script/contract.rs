//! The scalar part of a step's JSON contract shared by all script languages.

use std::any::TypeId;
use std::sync::Arc;

use serde_json::Value;

use super::language::{Tongue, parts};
use crate::error::{Error, Result};
use crate::workflow::failure;
use crate::workflow::scheduler::StepBody;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Boolean,
    Integer,
    Number,
    Null,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Scalar {
    kind: Kind,
    optional: bool,
}

impl Scalar {
    pub(super) fn of<T: 'static>() -> Option<Self> {
        // § jykpjtmsh@byypp
        // Compare identities, including aliases. Rust type names have no stable grammar.
        macro_rules! recognize {
            ($kind:ident: $($t:ty),+) => {$(
                if TypeId::of::<T>() == TypeId::of::<$t>() {
                    return Some(Self { kind: Kind::$kind, optional: false });
                }
                if TypeId::of::<T>() == TypeId::of::<Option<$t>>() {
                    return Some(Self { kind: Kind::$kind, optional: true });
                }
            )+};
        }
        recognize!(Text: String, &'static str, char);
        recognize!(Boolean: bool);
        recognize!(Integer: i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize);
        recognize!(Number: f32, f64);
        recognize!(Null: ());
        None
    }

    fn spelling(self, tongue: Tongue) -> String {
        // § jykpjtmsh@ye8jn
        use Kind::*;
        let word = match tongue {
            #[cfg(feature = "luau-runner")]
            Tongue::Luau => match self.kind {
                Text => "string",
                Boolean => "boolean",
                Integer | Number => "number",
                Null => "nil",
            },
            #[cfg(feature = "javascript-runner")]
            Tongue::JavaScript => match self.kind {
                Text => "string",
                Boolean => "boolean",
                Integer | Number => "number",
                Null => "null",
            },
            #[cfg(feature = "python-runner")]
            Tongue::Python => match self.kind {
                Text => "str",
                Boolean => "bool",
                Integer => "int",
                Number => "float",
                Null => "None",
            },
        };
        if !self.optional || self.kind == Null {
            return word.to_owned();
        }
        match tongue {
            #[cfg(feature = "luau-runner")]
            Tongue::Luau => format!("{word}?"),
            #[cfg(feature = "javascript-runner")]
            Tongue::JavaScript => format!("{word} | null"),
            #[cfg(feature = "python-runner")]
            Tongue::Python => format!("{word} | None"),
        }
    }

    fn read(tongue: Tongue, text: &str) -> Option<Self> {
        // § jykpjtmsh@gkaw9
        use Kind::*;
        let text = ungroup(text);
        let null = Self {
            kind: Null,
            optional: false,
        }
        .spelling(tongue);
        let (word, optional) = match text.split_once('|') {
            Some((a, b)) if ungroup(a) == null => (b, true),
            Some((a, b)) if ungroup(b) == null => (a, true),
            #[cfg(feature = "luau-runner")]
            None if tongue == Tongue::Luau && text.ends_with('?') => {
                (text[..text.len() - 1].trim(), true)
            }
            _ => (text, false),
        };
        [Text, Boolean, Number, Integer, Null]
            .into_iter()
            .find(|&kind| {
                Self {
                    kind,
                    optional: false,
                }
                .spelling(tongue)
                    == ungroup(word)
            })
            .map(|kind| Self { kind, optional })
    }

    fn accepts(self, value: &Value) -> bool {
        // § one jykpjtmsh.a@t28dk, jykpjtmsh.b@a3xzb
        (self.optional && value.is_null())
            || match self.kind {
                Kind::Text => value.is_string(),
                Kind::Boolean => value.is_boolean(),
                Kind::Integer => value.is_i64() || value.is_u64(),
                Kind::Number => value.is_number(),
                Kind::Null => value.is_null(),
            }
    }
}

fn ungroup(mut text: &str) -> &str {
    text = text.trim();
    while let Some(inner) = text.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        // In `(number) | (null)` the two parentheses belong to different arms.
        let mut depth = 0;
        for c in inner.chars() {
            match c {
                ')' if depth == 0 => return text,
                ')' => depth -= 1,
                '(' => depth += 1,
                _ => {}
            }
        }
        text = inner.trim();
    }
    text
}

// Commas in a record, a tuple or a quoted literal belong to the type.
fn parameters(params: &str) -> impl Iterator<Item = &str> {
    let (mut quote, mut escaped, mut arrow, mut depth) = (None, false, false, 0usize);
    params
        .split(move |c| {
            if let Some(delimiter) = quote {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == delimiter {
                    quote = None;
                }
            } else {
                match c {
                    '\'' | '"' | '`' => quote = Some(c),
                    '[' | '(' | '{' | '<' => depth += 1,
                    ']' | ')' | '}' => depth = depth.saturating_sub(1),
                    '>' if !arrow => depth = depth.saturating_sub(1),
                    ',' if depth == 0 => return true,
                    _ => {}
                }
                // A function arrow does not close a generic.
                arrow = c == '-' || c == '=';
            }
            false
        })
        .map(str::trim)
        .filter(|p| !matches!(*p, "" | "/"))
}

/// An unknown Serde type stays under the embedder's control.
#[derive(Clone)]
pub struct Contract {
    arguments: Vec<Option<Scalar>>,
    defaults: Vec<bool>,
    result: Option<Scalar>,
}

impl Contract {
    pub(super) fn new(arguments: Vec<Option<Scalar>>, result: Option<Scalar>) -> Self {
        Self {
            defaults: vec![false; arguments.len()],
            arguments,
            result,
        }
    }

    pub(super) fn signature(&self, tongue: Tongue) -> Option<String> {
        // § jykpjtmsh@v45rm
        let result = self.result?.spelling(tongue);
        let mut params = Vec::new();
        for (i, arg) in self.arguments.iter().enumerate() {
            let arg = (*arg)?;
            let name = format!("arg{}", i + 1);
            let ty = arg.spelling(tongue);
            #[cfg(any(feature = "javascript-runner", feature = "python-runner"))]
            let trailing = self.arguments[i..]
                .iter()
                .all(|a| a.is_some_and(|s| s.optional || s.kind == Kind::Null));
            params.push(match tongue {
                #[cfg(feature = "javascript-runner")]
                Tongue::JavaScript if trailing => format!("{name}?: {ty}"),
                #[cfg(feature = "python-runner")]
                Tongue::Python if trailing => format!("{name}: {ty} = ..."),
                _ => format!("{name}: {ty}"),
            });
        }
        #[cfg(feature = "python-runner")]
        if tongue == Tongue::Python && !params.is_empty() {
            params.push("/".to_owned());
        }
        Some(format!("({}) -> {result}", params.join(", ")))
    }

    pub(super) fn declare(&mut self, tongue: Tongue, name: &str, signature: &str) -> Result<()> {
        // § jykpjtmsh@34ef0
        let Some((_, params, result)) = parts(signature) else {
            return Ok(());
        };
        let conflict = |what: &str| {
            Error::ConfigError(format!(
                "the {what} of step {name:?} disagrees with its Rust type in {signature:?}"
            ))
        };
        let merge = |slot: &mut Option<Scalar>, declared: Scalar, what: &str| {
            if let Some(rust) = *slot {
                if rust.spelling(tongue) != declared.spelling(tongue) {
                    return Err(conflict(what));
                }
            } else {
                *slot = Some(declared);
            }
            Ok(())
        };
        if let Some(s) = Scalar::read(tongue, result) {
            merge(&mut self.result, s, "result")?;
        }
        let args: Vec<_> = parameters(params)
            .map(|p| {
                let (label, ty) = p.split_once(':').unwrap_or(("", p));
                let (ty, default) = ty
                    .split_once('=')
                    .filter(|(_, rhs)| !rhs.starts_with('>'))
                    .map_or((ty, false), |(t, _)| (t, true));
                Scalar::read(tongue, ty).map(|s| (s, default || label.trim_end().ends_with('?')))
            })
            .collect();
        if args.len() != self.arguments.len() {
            if args.iter().all(Option::is_some) {
                return Err(conflict("argument count"));
            }
            return Ok(());
        }
        for (i, arg) in args.into_iter().enumerate() {
            if let Some((s, default)) = arg {
                let what = format!("argument {}", i + 1);
                if default && self.arguments[i].is_some_and(|rust| !rust.accepts(&Value::Null)) {
                    return Err(conflict(&what));
                }
                self.defaults[i] = default;
                merge(&mut self.arguments[i], s, &what)?;
            }
        }
        Ok(())
    }

    pub(super) fn check_arguments(&self, args: &[Value]) -> std::result::Result<(), String> {
        // § jykpjtmsh.a@zqyp5
        for (i, scalar) in self.arguments.iter().enumerate() {
            if i >= args.len() && self.defaults[i] {
                continue;
            }
            if scalar.is_some_and(|s| !s.accepts(args.get(i).unwrap_or(&Value::Null))) {
                return Err(format!(
                    "argument {} does not match the step signature",
                    i + 1
                ));
            }
        }
        Ok(())
    }

    pub(super) fn checked(&self, body: StepBody) -> StepBody {
        // § jykpjtmsh.b@cs38z
        let Some(result) = self.result else {
            return body;
        };
        Arc::new(move || {
            let attempt = body();
            Box::pin(async move {
                let bytes = attempt.await?;
                if !serde_json::from_slice(&bytes).is_ok_and(|v| result.accepts(&v)) {
                    return Err(failure(
                        "Json",
                        "result does not match the step signature".into(),
                        false,
                    ));
                }
                Ok(bytes)
            })
        })
    }

    pub(super) fn recorded(&self, value: Value) -> Result<Value> {
        // § jykpjtmsh.b@3pq64
        if self.result.is_some_and(|s| !s.accepts(&value)) {
            return Err(Error::Protocol(
                "recorded result does not match the step signature".into(),
            ));
        }
        Ok(value)
    }
}
