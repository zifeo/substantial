use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};
use syn::spanned::Spanned;
use syn::{Attribute, Expr, FnArg, Ident, ItemFn, LitStr, Pat, ReturnType, Type, Visibility};

use crate::names;

/// The parts of a workflow that its native and its Wasm expansions share.
pub struct Workflow {
    pub docs: Vec<Attribute>,
    pub vis: Visibility,
    pub ident: Ident,
    pub has_input: bool,
    pub output: TokenStream,
    /// The function as written, private and renamed.
    pub body: ItemFn,
}

pub fn parse(item: TokenStream) -> syn::Result<Workflow> {
    let mut f: ItemFn = syn::parse2(item)?;
    let sig = &f.sig;
    if sig.asyncness.is_none() {
        return Err(syn::Error::new(
            sig.fn_token.span(),
            "a workflow is an async fn",
        ));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(
            sig.generics.span(),
            "a workflow has no generics",
        ));
    }
    let ret = match &sig.output {
        ReturnType::Type(_, ty) => ty.clone(),
        ReturnType::Default => {
            return Err(syn::Error::new(
                sig.span(),
                "a workflow returns a Result<_>",
            ));
        }
    };
    let has_input = match sig.inputs.len() {
        1 => false,
        2 => true,
        _ => {
            return Err(syn::Error::new(
                sig.inputs.span(),
                "a workflow takes a Context, then its input if it has one",
            ));
        }
    };
    if let Some(FnArg::Typed(input)) = sig.inputs.iter().nth(1) {
        object_input(&input.ty)?;
    }
    let context = match &sig.inputs[0] {
        FnArg::Receiver(r) => return Err(syn::Error::new(r.span(), "a workflow takes no self")),
        FnArg::Typed(t) => match &*t.pat {
            Pat::Ident(p) => Some(p.ident.clone()),
            _ => None,
        },
    };
    let ident = sig.ident.clone();
    let output = quote_spanned!(ret.span()=> <#ret as ::substantial::__macro::Returns>::Value);
    let (docs, attrs) = f.attrs.drain(..).partition(|a| a.path().is_ident("doc"));
    f.attrs = attrs;
    f.sig.ident = Ident::new("__substantial_workflow", Span::mixed_site());
    // The context is in the signature of every workflow, used or not.
    if let Some(c) = context {
        let block = &f.block;
        f.block = syn::parse_quote_spanned!(block.span()=> { let _ = &#c; #block });
    }
    Ok(Workflow {
        docs,
        vis: std::mem::replace(&mut f.vis, Visibility::Inherited),
        ident,
        has_input,
        output,
        body: f,
    })
}

pub fn expand(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let mut name: Option<LitStr> = None;
    let mut version: Option<Expr> = None;
    let mut step_timeout: Option<Expr> = None;
    let mut heartbeat_timeout: Option<Expr> = None;
    let mut retention: Option<Expr> = None;
    let mut linger: Option<Expr> = None;
    let mut budget: Option<Expr> = None;
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("version") {
            version = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("step_timeout") {
            step_timeout = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("heartbeat_timeout") {
            heartbeat_timeout = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("retention") {
            retention = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("linger") {
            linger = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("budget") {
            budget = Some(meta.value()?.parse()?);
        } else {
            return Err(meta.error(
                "expected `name = \"..\"`, `version = ..`, `step_timeout = ..`, \
                 `heartbeat_timeout = ..`, `retention = ..`, `linger = ..` or `budget = ..`",
            ));
        }
        Ok(())
    });
    syn::parse::Parser::parse2(parser, args)?;
    let Workflow {
        docs,
        vis,
        ident,
        has_input,
        output,
        body: f,
    } = parse(item)?;
    let name = name.unwrap_or_else(|| names::of(&ident));
    names::key(&name)?;
    let constructor = match has_input {
        true => quote!(new),
        false => quote!(without_input),
    };
    let body = &f.sig.ident;
    let version = version.map(|v| quote!(.with_version(#v)));
    let step_timeout = step_timeout.map(|t| quote!(.with_step_timeout(#t)));
    let heartbeat_timeout = heartbeat_timeout.map(|t| quote!(.with_heartbeat_timeout(#t)));
    let retention = retention.map(|r| quote!(.with_retention(#r)));
    let linger = linger.map(|l| quote!(.with_linger(#l)));
    let budget = budget.map(|b| quote!(.with_budget(#b)));
    Ok(quote! {
        #(#docs)*
        #[allow(non_camel_case_types)]
        #[derive(Clone, Copy, Debug)]
        #vis struct #ident;

        impl ::substantial::AsWorkflow for #ident {
            type Output = #output;

            fn workflow(&self) -> ::substantial::Workflow<Self::Output> {
                #f
                ::substantial::Workflow::#constructor(#name, #body)#version #step_timeout #heartbeat_timeout #retention #linger #budget
            }
        }
    })
}

/// Types that never deserialize from a JSON object; any other is checked when a run starts.
const NOT_OBJECTS: &[&str] = &[
    "bool",
    "char",
    "str",
    "String",
    "i8",
    "i16",
    "i32",
    "i64",
    "i128",
    "isize",
    "u8",
    "u16",
    "u32",
    "u64",
    "u128",
    "usize",
    "f32",
    "f64",
    "Vec",
    "VecDeque",
    "LinkedList",
    "HashSet",
    "BTreeSet",
    "BinaryHeap",
];

/// A workflow's input is one JSON object (I-5): a scalar, a string, a sequence or a tuple is
/// refused when the code compiles.
fn object_input(ty: &Type) -> syn::Result<()> {
    let refused = match ty {
        Type::Paren(p) => return object_input(&p.elem),
        Type::Group(g) => return object_input(&g.elem),
        Type::Tuple(_) | Type::Array(_) | Type::Slice(_) | Type::Reference(_) => true,
        Type::Path(p) if p.qself.is_none() => p
            .path
            .segments
            .last()
            .is_some_and(|s| NOT_OBJECTS.contains(&s.ident.to_string().as_str())),
        _ => false,
    };
    if refused {
        return Err(syn::Error::new(
            ty.span(),
            "a workflow input is a struct or a map, as it is one JSON object",
        ));
    }
    Ok(())
}
