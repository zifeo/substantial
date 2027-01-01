//! What the macros refuse, with the message the code then fails to compile with.

use proc_macro2::TokenStream;
use quote::quote;

use crate::{step, wasm, workflow};

type Expand = fn(TokenStream, TokenStream) -> syn::Result<TokenStream>;

/// The native expansion, then the Wasm one.
const STEP: [Expand; 2] = [step::expand, wasm::step];
const WORKFLOW: [Expand; 2] = [workflow::expand, wasm::workflow];

fn refused(expands: &[Expand], args: TokenStream, item: TokenStream, message: &str) {
    for expand in expands {
        match expand(args.clone(), item.clone()) {
            Ok(tokens) => panic!("expanded to {tokens}"),
            Err(e) => assert!(e.to_string().contains(message), "{e}"),
        }
    }
}

#[test]
fn a_step_is_an_async_fn_of_values_or_shared_references() {
    for (item, message) in [
        (
            quote!(
                fn f() -> R {
                    x
                }
            ),
            "a step is an async fn",
        ),
        (
            quote!(
                async fn f<T>(t: T) -> R {
                    x
                }
            ),
            "a step has no generics",
        ),
        (
            quote!(
                async fn f(self) -> R {
                    x
                }
            ),
            "a step takes no self",
        ),
        (
            quote!(
                async fn f(v: &mut Vec<u8>) -> R {
                    x
                }
            ),
            "a step takes no &mut",
        ),
        (
            quote!(
                async fn f(s: &'static str) -> R {
                    x
                }
            ),
            "a step's reference has no lifetime",
        ),
        (
            quote!(
                async fn f() {}
            ),
            "a step returns a Result",
        ),
    ] {
        refused(&STEP, quote!(), item, message);
    }
    for (args, message) in [
        (quote!(name = "a step"), "step name \"a step\""),
        (
            quote!(name = "substantial.charge"),
            "step name \"substantial.charge\" starts with substantial., which is reserved",
        ),
        (
            quote!(name = "schedule.next"),
            "the step name \"schedule.next\" is reserved for c.schedule()",
        ),
        (
            quote!(name = "charge.undo"),
            "step name \"charge.undo\" ends with .undo, which is reserved",
        ),
        (
            quote!(retries = 3),
            "expected `name`, `retry`, `timeout`, `heartbeat_timeout` or `undo`",
        ),
    ] {
        refused(
            &STEP,
            args,
            quote!(
                async fn f() -> R {
                    x
                }
            ),
            message,
        );
    }
}

#[test]
fn a_workflow_takes_a_context_then_its_input() {
    for (item, message) in [
        (
            quote!(
                async fn w() -> R {
                    x
                }
            ),
            "a workflow takes a Context",
        ),
        (
            quote!(
                async fn w(c: Context, a: A, b: B) -> R {
                    x
                }
            ),
            "a workflow takes a Context",
        ),
        (
            quote!(
                async fn w(self) -> R {
                    x
                }
            ),
            "a workflow takes no self",
        ),
        (
            quote!(
                fn w(c: Context) -> R {
                    x
                }
            ),
            "a workflow is an async fn",
        ),
        (
            quote!(
                async fn w<T>(c: Context) -> R {
                    x
                }
            ),
            "a workflow has no generics",
        ),
        (
            quote!(
                async fn w(c: Context) {}
            ),
            "a workflow returns a Result",
        ),
    ] {
        refused(&WORKFLOW, quote!(), item, message);
    }
}

#[test]
fn a_native_workflow_takes_its_name_and_settings_from_its_options() {
    for (args, message) in [
        (quote!(name = "Backup"), "workflow name \"Backup\""),
        (
            quote!(name = "substantial.x"),
            "workflow name \"substantial.x\" must match [a-z0-9._-]{1,100}, . and .. excepted, \
             and not start with substantial.",
        ),
        (
            quote!(versions = 2),
            "expected `name = \"..\"`, `version = ..`",
        ),
    ] {
        let item = quote!(
            async fn w(c: Context) -> R {
                x
            }
        );
        refused(&[workflow::expand], args, item, message);
    }
    let expanded = workflow::expand(
        quote!(name = "backup", version = 2),
        quote!(
            async fn backup_v2(c: Context) -> R {
                x
            }
        ),
    )
    .unwrap()
    .to_string();
    assert!(expanded.contains("struct backup_v2"), "{expanded}");
    assert!(expanded.contains("with_version (2)"), "{expanded}");
}

#[test]
fn a_wasm_workflow_takes_no_option() {
    refused(
        &[wasm::workflow],
        quote!(name = "backup"),
        quote!(
            async fn w(c: Context) -> R {
                x
            }
        ),
        "a Wasm workflow takes its name, version and settings from the worker serving it",
    );
}

#[test]
fn a_native_workflow_input_is_a_struct_or_a_map() {
    for input in [
        quote!(i64),
        quote!(String),
        quote!(std::vec::Vec<u8>),
        quote!((u32, u32)),
        quote!(()),
        quote!([u8; 4]),
    ] {
        refused(
            &[workflow::expand],
            quote!(),
            quote!(async fn w(c: Context, x: #input) -> R { x }),
            "a workflow input is a struct or a map",
        );
    }
    for input in [
        quote!(Input),
        quote!(HashMap<String, u32>),
        quote!(serde_json::Value),
    ] {
        let expanded = workflow::expand(
            quote!(),
            quote!(async fn w(c: Context, x: #input) -> R { x }),
        );
        assert!(expanded.is_ok(), "{input}");
    }
}
