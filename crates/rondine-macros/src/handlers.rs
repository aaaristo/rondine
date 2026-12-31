use crate::util::{check_cron, route_params};
use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote, quote_spanned};
use syn::parse::{Parse, ParseStream, Parser};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Error, Expr, FnArg, GenericArgument, Ident, ItemFn, LitStr, Meta, PathArguments, Result, Token, Type};

struct EndpointArgs {
    method: Ident,
    path: LitStr,
    /// Seconds.
    timeout: Option<u64>,
}

impl Parse for EndpointArgs {
    fn parse(input: ParseStream) -> Result<Self> {
        let method: Ident = input.parse()?;
        let path: LitStr = input.parse()?;
        let mut timeout = None;
        if !input.is_empty() {
            let expected = "expected `#[endpoint(METHOD \"/path\")]` or `#[endpoint(METHOD \"/path\", timeout = 60)]`";
            input.parse::<Token![,]>().map_err(|e| Error::new(e.span(), expected))?;
            let key: Ident = input.parse()?;
            if key != "timeout" {
                return Err(Error::new_spanned(key, expected));
            }
            input.parse::<Token![=]>()?;
            let secs: syn::LitInt = input.parse()?;
            timeout = Some(timeout_secs(&secs)?);
            if !input.is_empty() {
                return Err(input.error(expected));
            }
        }
        Ok(EndpointArgs { method, path, timeout })
    }
}

fn timeout_secs(secs: &syn::LitInt) -> Result<u64> {
    match secs.base10_parse::<u64>()? {
        n @ 1..=225 => Ok(n),
        _ => Err(Error::new_spanned(secs, "the timeout is 1 to 225 seconds, which is what every cloud allows")),
    }
}

/// Checks the common shape of handler functions and returns the argument types.
fn handler_args(func: &ItemFn, what: &str) -> Result<Vec<Type>> {
    if func.sig.asyncness.is_none() {
        return Err(Error::new_spanned(func.sig.fn_token, format!("{what} functions must be `async fn`")));
    }
    if !func.sig.generics.params.is_empty() {
        return Err(Error::new_spanned(&func.sig.generics, format!("{what} functions cannot be generic")));
    }
    func.sig
        .inputs
        .iter()
        .map(|a| match a {
            FnArg::Typed(pt) => Ok((*pt.ty).clone()),
            FnArg::Receiver(r) => Err(Error::new_spanned(r, format!("{what} functions cannot take `self`"))),
        })
        .collect()
}

/// `Wrapper<Inner>` → `Some(Inner)` when the last path segment is `wrapper`.
fn generic_of<'a>(ty: &'a Type, wrapper: &str) -> Option<&'a Type> {
    let Type::Path(tp) = ty else { return None };
    let seg = tp.path.segments.last()?;
    if seg.ident != wrapper {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &seg.arguments else { return None };
    args.args.iter().find_map(|a| match a {
        GenericArgument::Type(t) => Some(t),
        _ => None,
    })
}

/// The unit struct that replaces the function, plus the function as `Name::call`.
fn struct_and_call(func: &ItemFn) -> TokenStream {
    let vis = &func.vis;
    let name = &func.sig.ident;
    let mut sig = func.sig.clone();
    sig.ident = Ident::new("call", name.span());
    let attrs = &func.attrs;
    let block = &func.block;
    quote! {
        #(#attrs)*
        #[allow(non_camel_case_types)]
        #[derive(Debug, Clone, Copy)]
        #vis struct #name;

        impl #name {
            #[doc(hidden)]
            #[allow(clippy::too_many_arguments)]
            #vis #sig #block
        }
    }
}

pub fn endpoint(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let args: EndpointArgs = syn::parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "endpoint")?;

    let method_str = args.method.to_string();
    if !["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"].contains(&method_str.as_str()) {
        return Err(Error::new_spanned(&args.method, "expected GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS"));
    }
    let path = args.path.value();
    let params = route_params(&path).map_err(|m| Error::new_spanned(&args.path, m))?;

    // compile-time check: the Path extractor must take exactly the route's parameters
    for ty in &tys {
        if let Some(inner) = generic_of(ty, "Path") {
            let n = match inner {
                Type::Tuple(t) => t.elems.len(),
                _ => 1,
            };
            if n != params.len() {
                let listed = params.iter().map(|p| format!("{{{p}}}")).collect::<Vec<_>>().join(", ");
                return Err(Error::new_spanned(
                    ty,
                    format!(
                        "route `{path}` has {} path parameter(s) [{listed}] but this Path extracts {n}",
                        params.len()
                    ),
                ));
            }
        }
    }

    let name = &func.sig.ident;
    let name_str = name.to_string();
    let method = &args.method;
    let arg_idents: Vec<Ident> = (0..tys.len()).map(|i| format_ident!("__arg{}", i)).collect();
    let extracts = tys.iter().zip(&arg_idents).map(|(ty, id)| {
        quote_spanned! {ty.span()=>
            let #id = match <#ty as ::rondine::http::FromRequest>::from_request(&__req, &__ctx) {
                ::std::result::Result::Ok(v) => v,
                ::std::result::Result::Err(e) => return ::rondine::http::IntoResponse::into_response(e),
            };
        }
    });
    let def = struct_and_call(&func);
    let timeout = args.timeout.map(|s| quote!(.timeout(::std::time::Duration::from_secs(#s))));

    Ok(quote! {
        #def

        impl ::rondine::app::IntoEndpoint for #name {
            fn into_endpoint(self) -> ::rondine::app::EndpointDef {
                ::rondine::app::EndpointDef::new(
                    ::rondine::http::Method::#method,
                    #path,
                    #name_str,
                    |__ctx: ::rondine::Ctx, __req: ::rondine::http::RawRequest|
                        -> ::rondine::BoxFuture<'static, ::rondine::http::RawResponse> {
                        ::std::boxed::Box::pin(async move {
                            #(#extracts)*
                            ::rondine::http::IntoResponse::into_response(#name::call(#(#arg_idents),*).await)
                        })
                    },
                )
                #timeout
                #(.takes(<#tys as ::rondine::http::FromRequest>::USER))*
            }
        }
    })
}

fn two_args(func: &ItemFn, tys: &[Type], what: &str, second: &str) -> Result<()> {
    if tys.len() != 2 {
        return Err(Error::new_spanned(
            &func.sig.inputs,
            format!("{what} functions take exactly two arguments: `(ctx: Ctx, {second})`"),
        ));
    }
    Ok(())
}

pub fn on_change(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_change")?;
    two_args(&func, &tys, "on_change", "change: Change<Entity>")?;

    let mut entity: Option<Type> = None;
    let mut origin = quote!(Local);
    for m in metas {
        match m {
            Meta::Path(p) => entity = Some(Type::Path(syn::TypePath { qself: None, path: p })),
            Meta::NameValue(nv) if nv.path.is_ident("origin") => {
                let v = match &nv.value {
                    Expr::Path(p) => p.path.get_ident().map(|i| i.to_string()),
                    _ => None,
                };
                origin = match v.as_deref() {
                    Some("local") => quote!(Local),
                    Some("any") => quote!(Any),
                    _ => return Err(Error::new_spanned(nv.value, "expected `origin = local` or `origin = any`")),
                };
            }
            other => return Err(Error::new_spanned(other, "expected an entity type and/or `origin = local|any`")),
        }
    }
    let inferred = generic_of(&tys[1], "Change")
        .cloned()
        .ok_or_else(|| Error::new_spanned(&tys[1], "the second argument must be `Change<YourEntity>`"))?;
    let entity = entity.unwrap_or(inferred);

    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoChangeHandler for #name {
            fn into_change_handler(self) -> ::rondine::app::ChangeHandlerDef {
                ::rondine::app::ChangeHandlerDef::new::<#entity, _>(
                    #name_str,
                    ::rondine::change::ChangeOrigin::#origin,
                    |__ctx, __change| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __change).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn on_message(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    if !attr.is_empty() {
        return Err(Error::new(Span::call_site(), "#[on_message] takes no arguments; the queue comes from the message type"));
    }
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_message")?;
    two_args(&func, &tys, "on_message", "message: YourMessage")?;
    let msg = &tys[1];
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoMessageHandler for #name {
            fn into_message_handler(self) -> ::rondine::app::MessageHandlerDef {
                ::rondine::app::MessageHandlerDef::new::<#msg, _>(
                    #name_str,
                    |__ctx, __msg| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __msg).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn on_upload(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_upload")?;
    two_args(&func, &tys, "on_upload", "file: BlobRef")?;

    let mut bucket = None;
    let mut prefix = LitStr::new("", Span::call_site());
    for m in metas {
        match m {
            Meta::Path(p) if bucket.is_none() => bucket = Some(p),
            Meta::NameValue(nv) if nv.path.is_ident("prefix") => match nv.value {
                Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => prefix = s,
                other => return Err(Error::new_spanned(other, "expected `prefix = \"raw/\"`")),
            },
            other => return Err(Error::new_spanned(other, "expected one bucket and optionally `prefix = \"raw/\"`")),
        }
    }
    let bucket = bucket.ok_or_else(|| Error::new(Span::call_site(), "name the bucket: `#[on_upload(Photos)]`"))?;
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoUploadHandler for #name {
            fn into_upload_handler(self) -> ::rondine::app::UploadHandlerDef {
                ::rondine::app::UploadHandlerDef::new::<#bucket, _>(
                    #name_str,
                    #prefix,
                    |__ctx, __file| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __file).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn schedule(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "schedule")?;
    two_args(&func, &tys, "schedule", "tick: Tick")?;

    let mut cron: Option<LitStr> = None;
    let mut run = quote!(OnceGlobally);
    for m in metas {
        match m {
            Meta::NameValue(nv) if nv.path.is_ident("cron") => match &nv.value {
                Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => {
                    check_cron(&s.value()).map_err(|msg| Error::new_spanned(s, msg))?;
                    cron = Some(s.clone());
                }
                other => return Err(Error::new_spanned(other, "expected `cron = \"m h dom mon dow\"`")),
            },
            Meta::NameValue(nv) if nv.path.is_ident("run") => {
                let v = match &nv.value {
                    Expr::Path(p) => p.path.get_ident().map(|i| i.to_string()),
                    _ => None,
                };
                run = match v.as_deref() {
                    Some("once_globally") => quote!(OnceGlobally),
                    Some("every_region") => quote!(EveryRegion),
                    _ => return Err(Error::new_spanned(nv.value, "expected `run = once_globally` or `run = every_region`")),
                };
            }
            other => return Err(Error::new_spanned(other, "expected `cron = \"...\"` and optionally `run = once_globally|every_region`")),
        }
    }
    let cron = cron.ok_or_else(|| Error::new(Span::call_site(), "missing `cron = \"...\"`"))?;
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoSchedule for #name {
            fn into_schedule(self) -> ::rondine::app::ScheduleDef {
                ::rondine::app::ScheduleDef::new(
                    #name_str,
                    #cron,
                    ::rondine::schedule::RunPolicy::#run,
                    |__ctx, __tick| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __tick).await)
                        })
                    },
                )
            }
        }
    })
}

/// `Result<T>` or `Result<T, E>` → `T`.
fn ok_type(func: &ItemFn, what: &str) -> Result<Type> {
    let wrong = format!("a {what} returns `Result<T>`");
    let syn::ReturnType::Type(_, ty) = &func.sig.output else { return Err(Error::new_spanned(&func.sig, &wrong)) };
    generic_of(ty, "Result").cloned().ok_or_else(|| Error::new_spanned(ty, wrong))
}

pub fn piece(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "piece")?;
    two_args(&func, &tys, "piece", "input: YourInput")?;
    let mut timeout = 25;
    if !attr.is_empty() {
        let nv: syn::MetaNameValue = syn::parse2(attr)?;
        match (&nv.value, nv.path.is_ident("timeout")) {
            (Expr::Lit(syn::ExprLit { lit: syn::Lit::Int(secs), .. }), true) => timeout = timeout_secs(secs)?,
            _ => return Err(Error::new_spanned(nv, "expected `timeout = 60`, in seconds")),
        }
    }
    let (ctx, input, output) = (&tys[0], &tys[1], ok_type(&func, "piece")?);
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::fan_out::Piece for #name {
            const NAME: &'static str = #name_str;
            const TIMEOUT: u64 = #timeout;
            type Input = #input;
            type Output = #output;
            fn run(ctx: #ctx, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(ctx, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}

pub fn workflow(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "workflow")?;
    two_args(&func, &tys, "workflow", "input: YourInput")?;
    let name = &func.sig.ident;
    let mut stored = LitStr::new(&name.to_string().replace('_', "-"), name.span());
    if !attr.is_empty() {
        let nv: syn::MetaNameValue = syn::parse2(attr)?;
        match (&nv.value, nv.path.is_ident("name")) {
            (Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }), true) => stored = s.clone(),
            _ => return Err(Error::new_spanned(nv, "expected `name = \"...\"`")),
        }
    }
    let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if !(1..=40).contains(&stored.value().len()) || !stored.value().bytes().all(valid) {
        return Err(Error::new_spanned(&stored, "a workflow name has 1 to 40 characters of [a-z0-9-]"));
    }
    let (wf, input, output) = (&tys[0], &tys[1], ok_type(&func, "workflow")?);
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine_workflows::Workflow for #name {
            const NAME: &'static str = #stored;
            type Input = #input;
            type Output = #output;
            fn run(wf: #wf, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(wf, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}

const JOB_USAGE: &str = "expected `name = \"...\"`, `size = \"...\"`, `base = \"...\"` or `secrets`";

pub fn job(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "job")?;
    if tys.len() != 2 {
        return Err(Error::new_spanned(&func.sig.inputs, "job functions take exactly two arguments: `(job: Job, input: YourInput)`"));
    }
    let name = &func.sig.ident;
    let mut stored = LitStr::new(&name.to_string().replace('_', "-"), name.span());
    let mut size = quote!(Small);
    let mut base = quote!(::std::option::Option::None);
    let mut secrets = false;
    for meta in Punctuated::<syn::Meta, Token![,]>::parse_terminated.parse2(attr)? {
        let nv = match meta {
            syn::Meta::NameValue(nv) => nv,
            syn::Meta::Path(p) if p.is_ident("secrets") => {
                secrets = true;
                continue;
            }
            other => return Err(Error::new_spanned(other, JOB_USAGE)),
        };
        let Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) = &nv.value else {
            return Err(Error::new_spanned(&nv.value, "expected a string"));
        };
        if nv.path.is_ident("name") {
            stored = s.clone();
        } else if nv.path.is_ident("size") {
            size = match s.value().as_str() {
                "small" => quote!(Small),
                "medium" => quote!(Medium),
                "large" => quote!(Large),
                _ => return Err(Error::new_spanned(s, "a job is \"small\", \"medium\" or \"large\"")),
            };
        } else if nv.path.is_ident("base") {
            if s.value().is_empty() || s.value().contains(|c: char| c.is_whitespace() || c.is_ascii_uppercase()) {
                return Err(Error::new_spanned(s, "expected a container image with its digest, such as \"docker.io/library/debian@sha256:...\""));
            }
            base = quote!(::std::option::Option::Some(#s));
        } else {
            return Err(Error::new_spanned(&nv.path, JOB_USAGE));
        }
    }
    let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if !(1..=40).contains(&stored.value().len()) || !stored.value().bytes().all(valid) {
        return Err(Error::new_spanned(&stored, "a job name has 1 to 40 characters of [a-z0-9-]"));
    }
    let (job, input, output) = (&tys[0], &tys[1], ok_type(&func, "job")?);
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine_jobs::JobFn for #name {
            const NAME: &'static str = #stored;
            const SIZE: ::rondine_jobs::Size = ::rondine_jobs::Size::#size;
            const BASE: ::std::option::Option<&'static str> = #base;
            const SECRETS: bool = #secrets;
            type Input = #input;
            type Output = #output;
            fn run(job: #job, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(job, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}
