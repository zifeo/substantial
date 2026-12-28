//! The naming rules of I-17, checked when the code compiles.

use syn::ext::IdentExt;
use syn::{Ident, LitStr};

/// The name of a workflow or a step that gives none: its function's.
pub fn of(function: &Ident) -> LitStr {
    LitStr::new(&function.unraw().to_string(), function.span())
}

/// Workflow names go into store keys: `[a-z0-9._-]{1,100}`, `.` and `..` excepted, and not
/// starting with `substantial.`.
pub fn key(lit: &LitStr) -> syn::Result<()> {
    let name = lit.value();
    let allowed = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b);
    // § one px8dv58y7.b@1qezc
    if (1..=100).contains(&name.len())
        && name.bytes().all(allowed)
        && name != "."
        && name != ".."
        && !name.starts_with("substantial.")
    {
        return Ok(());
    }
    Err(syn::Error::new(
        lit.span(),
        format!(
            "workflow name {name:?} must match [a-z0-9._-]{{1,100}}, . and .. excepted, and not \
             start with substantial."
        ),
    ))
}

/// Step and message names: `[A-Za-z0-9._-]{1,128}`, `substantial.` being reserved.
pub fn call(lit: &LitStr, what: &str) -> syn::Result<()> {
    let name = lit.value();
    // § px8dv58y7.c@8wk6b
    if name.starts_with("substantial.") {
        return Err(syn::Error::new(
            lit.span(),
            format!("{what} name {name:?} starts with substantial., which is reserved"),
        ));
    }
    // § end px8dv58y7.c
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
    if (1..=128).contains(&name.len()) && name.bytes().all(allowed) {
        return Ok(());
    }
    Err(syn::Error::new(
        lit.span(),
        format!("{what} name {name:?} must match [A-Za-z0-9._-]{{1,128}}"),
    ))
}

/// `schedule.next` is the step `c.schedule()` records its fires in.
pub fn not_reserved(lit: &LitStr) -> syn::Result<()> {
    const RESERVED: &str = "schedule.next";
    // § vnykycs34.b@75r1y
    if lit.value() != RESERVED {
        return Ok(());
    }
    Err(syn::Error::new(
        lit.span(),
        format!("the step name {RESERVED:?} is reserved for c.schedule()"),
    ))
}
