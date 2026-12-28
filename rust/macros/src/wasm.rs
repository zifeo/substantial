//! The macros of a Wasm workflow, which `substantial` re-exports for wasm32: they expand to the
//! `__macro` module of `substantial-wasm-sdk`, which `substantial` re-exports there.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Ident, Path, Token};

use crate::names;
use crate::step::{self, Step};
use crate::workflow::{self, Workflow};

pub fn workflow(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    // § c7aw13gws.d@96zr1
    if !args.is_empty() {
        return Err(syn::Error::new(
            args.span(),
            "a Wasm workflow takes its name, version and settings from the worker serving it",
        ));
    }
    // § end c7aw13gws.d
    let Workflow {
        docs,
        vis,
        ident,
        has_input,
        output,
        body: f,
    } = workflow::parse(item)?;
    let name = names::of(&ident);
    let runner = match has_input {
        true => quote!(run_workflow),
        false => quote!(run_without_input),
    };
    let body = &f.sig.ident;
    Ok(quote! {
        #(#docs)*
        #[allow(non_camel_case_types)]
        #[derive(Clone, Copy, Debug)]
        #vis struct #ident;

        impl ::substantial::AsWorkflow for #ident {
            type Output = #output;

            fn workflow(&self) -> ::substantial::Workflow<#output> {
                ::substantial::Workflow::named(#name)
            }
        }

        impl ::substantial::__macro::Workflow for #ident {
            fn run(
                &self,
                input: ::std::string::String,
            ) -> ::core::result::Result<::std::string::String, ::substantial::__macro::End> {
                #f
                ::substantial::__macro::#runner(input, #body)
            }
        }
    })
}

pub fn step(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let step = step::parse(args, item)?;
    let args = step.names("__arg");
    let lent = step.passed(&args);
    let Step {
        docs,
        vis,
        ident,
        name,
        types,
        borrowed,
        output,
        settings,
        undo,
        body: f,
    } = &step;
    // The type each parameter decodes into in an attempt: the owned form of a reference.
    let owned: Vec<TokenStream> = (types.iter().zip(borrowed))
        .map(|(ty, b)| match b {
            Some(elem) => quote!(<#elem as ::std::borrow::ToOwned>::Owned),
            None => quote!(#ty),
        })
        .collect();
    let body = &f.sig.ident;
    let entry = entry_name(ident);
    let undone = undo.iter().map(|_| quote!(.__undone()));
    // § one a5c1mfs8d@q31aw
    let undo = match undo {
        Some(undo) => quote!(::core::option::Option::Some(|__args| {
            ::std::boxed::Box::pin(async move {
                let (__value, #(#args,)*): (#output, #(#owned,)*) =
                    ::substantial::__macro::decode_arguments(&__args)?;
                ::substantial::__macro::undo_outcome(#undo(__value, #lent).await)
            })
        })),
        None => quote!(::core::option::Option::None),
    };
    Ok(quote! {
        #(#docs)*
        #vis fn #ident(#(#args: #types),*) -> impl ::core::future::Future<
            Output = ::substantial::Result<#output>,
        > + use<> {
            // § ztt9a58wy.a@0m5kt
            let __args = ::substantial::__macro::encode_arguments(&(#(&#args,)*));
            // § end ztt9a58wy.a
            async move {
                ::substantial::__macro::current_context()?
                    .__step::<#output>(#name, __args)
                    #settings
                    #(#undone)*
                    .await
            }
        }

        #[doc(hidden)]
        #[allow(non_snake_case)]
        #vis const fn #entry() -> ::substantial::__macro::StepEntry {
            #f
            ::substantial::__macro::StepEntry {
                name: #name,
                // § ztt9a58wy@p51vk
                attempt: |__args| ::std::boxed::Box::pin(async move {
                    let (#(#args,)*): (#(#owned,)*) = ::substantial::__macro::decode_arguments(&__args)?;
                    ::substantial::__macro::step_outcome(#body(#lent).await)
                }),
                // § end ztt9a58wy
                undo: #undo,
            }
        }
    })
}

fn entry_name(step: &Ident) -> Ident {
    format_ident!("__substantial_wasm_step_{}", step.unraw())
}

/// `export!(workflow, steps = [a, b])`.
struct Export {
    workflow: Path,
    steps: Vec<Path>,
}

impl Parse for Export {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let workflow: Path = input.parse()?;
        let mut steps = Vec::new();
        if input.parse::<Option<Token![,]>>()?.is_some() && !input.is_empty() {
            let key: Ident = input.parse()?;
            if key != "steps" {
                return Err(syn::Error::new(key.span(), "expected `steps = [..]`"));
            }
            input.parse::<Token![=]>()?;
            let list;
            syn::bracketed!(list in input);
            steps = Punctuated::<Path, Token![,]>::parse_terminated(&list)?
                .into_iter()
                .collect();
            input.parse::<Option<Token![,]>>()?;
        }
        Ok(Export { workflow, steps })
    }
}

pub fn checked(item: TokenStream) -> syn::Result<TokenStream> {
    let Export { workflow, steps } = syn::parse2(item)?;
    Ok(quote! {
        const _: () = {
            const fn workflow<W: ::substantial::AsWorkflow>(_: &W) {}
            workflow(&#workflow);
            #(let _ = #steps;)*
        };
    })
}

pub fn export(item: TokenStream) -> syn::Result<TokenStream> {
    let Export { workflow, steps } = syn::parse2(item)?;
    let entries: Vec<TokenStream> = (steps.iter())
        .map(|s| {
            let mut path = s.clone();
            let last = path.segments.last_mut().expect("a path has a segment");
            last.ident = entry_name(&last.ident);
            quote!(#path())
        })
        .collect();
    Ok(quote! {
        const _: () = {
            const _: () = ::core::assert!(
                ::substantial::__macro::distinct(&[#(#entries),*]),
                "two steps of `export!` have the same name, by which the runner calls them",
            );

            struct __SubstantialModule;

            impl ::substantial::__bindings::exports::substantial::wasm::workflow::Guest
                for __SubstantialModule
            {
                fn run(
                    input: ::std::string::String,
                ) -> ::core::result::Result<::std::string::String, ::substantial::__macro::End> {
                    ::substantial::__macro::Workflow::run(&#workflow, input)
                }

                fn step(
                    name: ::std::string::String,
                    args: ::std::string::String,
                ) -> ::core::result::Result<::std::string::String, ::substantial::__macro::StepError> {
                    ::substantial::__macro::run_step(&[#(#entries),*], &name, args)
                }
            }

            ::substantial::__bindings::__export_module!(__SubstantialModule);
        };
    })
}
